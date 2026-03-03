#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstring>
#include <glib-unix.h>
#include <gst/app/gstappsink.h>
#include <gst/app/gstappsrc.h>
#include <gst/gst.h>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <opencv2/opencv.hpp>
#include <sl/Camera.hpp>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include <zmq.hpp>  // 添加 ZMQ 头文件

#include "network_helper.hpp"
#include <libobsensor/ObSensor.hpp>

// ZMQ 相关配置（可通过命令行参数调整）
std::string zmq_sub_address = "tcp://127.0.0.1:5300";  // ZMQ 订阅地址
std::string zmq_topic = "";  // ZMQ 主题（为空则接收所有消息）

// Network Protocol Structures
struct CameraRequestData {
  int width;
  int height;
  int fps;
  int bitrate;
  int enableMvHevc;
  int renderMode;
  int port;
  std::string camera;
  std::string ip;

  CameraRequestData()
      : width(0), height(0), fps(0), bitrate(0), enableMvHevc(0), renderMode(0),
        port(0) {}
};

struct NetworkDataProtocol {
  std::string command;
  int length;
  std::vector<uint8_t> data;

  NetworkDataProtocol() : length(0) {}
  NetworkDataProtocol(const std::string &cmd, const std::vector<uint8_t> &d)
      : command(cmd), data(d), length(d.size()) {}
};

// Deserialization functions
class CameraRequestDeserializer {
public:
  static CameraRequestData deserialize(const std::vector<uint8_t> &data) {
    if (data.size() < 10) {
      throw std::invalid_argument("Data is too small for valid camera request");
    }

    size_t offset = 0;

    // Check magic bytes (0xCA, 0xFE)
    if (data[offset] != 0xCA || data[offset + 1] != 0xFE) {
      throw std::invalid_argument("Invalid magic bytes");
    }
    offset += 2;

    // Check protocol version
    uint8_t version = data[offset++];
    if (version != 1) {
      throw std::invalid_argument("Unsupported protocol version");
    }

    CameraRequestData result;

    // Read integer fields (7 * 4 bytes)
    if (offset + 28 > data.size()) {
      throw std::invalid_argument("Data too small for integer fields");
    }

    result.width = readInt32(data, offset);
    result.height = readInt32(data, offset + 4);
    result.fps = readInt32(data, offset + 8);
    result.bitrate = readInt32(data, offset + 12);
    result.enableMvHevc = readInt32(data, offset + 16);
    result.renderMode = readInt32(data, offset + 20);
    result.port = readInt32(data, offset + 24);
    offset += 28;

    // Read strings with compact encoding
    result.camera = readCompactString(data, offset);
    result.ip = readCompactString(data, offset);

    return result;
  }

private:
  static int32_t readInt32(const std::vector<uint8_t> &data, size_t offset) {
    if (offset + 4 > data.size()) {
      throw std::out_of_range("Not enough data to read int32");
    }

    // Little-endian format (matching C# BitConverter default)
    return static_cast<int32_t>((data[offset]) | (data[offset + 1] << 8) |
                                (data[offset + 2] << 16) |
                                (data[offset + 3] << 24));
  }

  static std::string readCompactString(const std::vector<uint8_t> &data,
                                       size_t &offset) {
    if (offset >= data.size()) {
      throw std::out_of_range("Not enough data to read string length");
    }

    uint8_t length = data[offset++];
    if (length == 0) {
      return std::string();
    }

    if (offset + length > data.size()) {
      throw std::out_of_range("Not enough data to read string content");
    }

    std::string result(reinterpret_cast<const char *>(&data[offset]), length);
    offset += length;
    return result;
  }
};

class NetworkDataProtocolDeserializer {
public:
  static NetworkDataProtocol deserialize(const std::vector<uint8_t> &buffer) {
    if (buffer.size() <
        8) { // Minimum: 4 bytes command length + 4 bytes data length
      throw std::invalid_argument("Buffer too small for valid protocol data");
    }

    size_t offset = 0;

    // Read command length
    int32_t commandLength = readInt32(buffer, offset);
    offset += 4;

    if (commandLength < 0 || offset + commandLength > buffer.size()) {
      throw std::invalid_argument("Invalid command length");
    }

    // Read command
    std::string command;
    if (commandLength > 0) {
      command = std::string(reinterpret_cast<const char *>(&buffer[offset]),
                            commandLength);
      // Remove any null terminators
      size_t nullPos = command.find('\0');
      if (nullPos != std::string::npos) {
        command = command.substr(0, nullPos);
      }
    }
    offset += commandLength;

    if (offset + 4 > buffer.size()) {
      throw std::invalid_argument("Buffer too small for data length");
    }

    // Read data length
    int32_t dataLength = readInt32(buffer, offset);
    offset += 4;

    if (dataLength < 0 || offset + dataLength > buffer.size()) {
      throw std::invalid_argument("Invalid data length");
    }

    // Read data
    std::vector<uint8_t> data;
    if (dataLength > 0) {
      data.assign(buffer.begin() + offset,
                  buffer.begin() + offset + dataLength);
    }

    return NetworkDataProtocol(command, data);
  }

private:
  static int32_t readInt32(const std::vector<uint8_t> &data, size_t offset) {
    if (offset + 4 > data.size()) {
      throw std::out_of_range("Not enough data to read int32");
    }

    // Little-endian format
    return static_cast<int32_t>((data[offset]) | (data[offset + 1] << 8) |
                                (data[offset + 2] << 16) |
                                (data[offset + 3] << 24));
  }
};

// Global camera configuration
CameraRequestData current_camera_config;

// Thread-safe global state
std::atomic<bool> stop_requested{false};
std::atomic<bool> streaming_active{false};
std::atomic<bool> encoding_enabled{false};
std::atomic<bool> send_enabled{false};
std::atomic<bool> preview_enabled{false};

// Thread management
std::unique_ptr<std::thread> listen_thread;
std::unique_ptr<std::thread> streaming_thread;
std::mutex config_mutex;
std::condition_variable streaming_cv;
std::mutex streaming_mutex;

// Network components
std::unique_ptr<TCPClient> sender_ptr;
std::unique_ptr<TCPServer> server_ptr;
std::string send_to_server = "";
int send_to_port = 0;

// ZMQ 相关全局变量
std::unique_ptr<zmq::context_t> zmq_context;
std::unique_ptr<zmq::socket_t> zmq_sub_socket;
std::mutex zmq_mutex;

void send_image_via_zmq(zmq::socket_t &zmq_pub, const cv::Mat &image, const std::string &topic="camera_test") {
  if (image.empty()) return;

  // 1. 编码成 JPEG
  std::vector<uchar> buf;
  std::vector<int> params = {cv::IMWRITE_JPEG_QUALITY, 80}; // 可以调节压缩质量
  if (!cv::imencode(".jpg", image, buf, params)) {
      std::cerr << "Failed to encode image to JPEG" << std::endl;
      return;
  }

  // 2. 发送 topic
  zmq::message_t topic_msg(topic.data(), topic.size());
  zmq_pub.send(topic_msg, zmq::send_flags::sndmore);

  // 3. 发送图片数据
  zmq::message_t image_msg(buf.data(), buf.size());
  zmq_pub.send(image_msg, zmq::send_flags::none);
}

// 初始化 ZMQ 订阅者
bool init_zmq_subscriber() {
  try {
    // 创建 ZMQ 上下文（单线程）
    zmq_context = std::make_unique<zmq::context_t>(1);
    // 创建 SUB 类型 socket
    zmq_sub_socket = std::make_unique<zmq::socket_t>(*zmq_context, ZMQ_SUB);
    
    // 设置接收高水位标记为 1，只保留最新的一条消息
    int hwm = 5;
    zmq_sub_socket->setsockopt(ZMQ_RCVHWM, &hwm, sizeof(hwm));

    int conflate = 1;
    zmq_sub_socket->setsockopt(ZMQ_CONFLATE, &conflate, sizeof(conflate));
    
    // 设置接收超时（避免阻塞）
    int timeout_ms = 100;
    zmq_sub_socket->setsockopt(ZMQ_RCVTIMEO, &timeout_ms, sizeof(timeout_ms));
    
    // 设置主题过滤（空字符串接收所有主题）
    zmq_sub_socket->set(zmq::sockopt::subscribe, zmq_topic);

    // 连接到 ZMQ 发布者
    std::cout << "Connecting to ZMQ publisher at: " << zmq_sub_address << std::endl;
    zmq_sub_socket->connect(zmq_sub_address);
    
    std::cout << "ZMQ subscriber initialized successfully" << std::endl;
    return true;
  } catch (const zmq::error_t &e) {
    std::cerr << "ZMQ initialization failed: " << e.what() << std::endl;
    zmq_sub_socket.reset();
    zmq_context.reset();
    return false;
  }
}

// 从 ZMQ 接收图片数据（JPEG 格式）
cv::Mat receive_image_from_zmq() {
  if (!zmq_sub_socket) {
      std::cerr << "ZMQ socket not initialized" << std::endl;
      return cv::Mat();
  }

  try {
      zmq::message_t topic_msg;
      zmq::message_t image_msg;

      using Clock = std::chrono::high_resolution_clock;

      long recv_duration = 0;
      long decode_duration = 0;

      // // ---------- recv topic ----------
      // auto t0 = Clock::now();
      // if (!zmq_sub_socket->recv(topic_msg, zmq::recv_flags::none)) {
      //     return cv::Mat();
      // }
      // auto t1 = Clock::now();
      // recv_duration =
      //     std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0).count();

      // std::cout << "[ZMQ] topic recv: " << recv_duration << " ms" << std::endl;

      // ---------- recv image ----------
      auto t0 = Clock::now();
      if (!zmq_sub_socket->recv(image_msg, zmq::recv_flags::none)) {
          std::cerr << "Failed to receive image data from ZMQ" << std::endl;
          return cv::Mat();
      }
      auto t1 = Clock::now();
      recv_duration =
          std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0).count();

      std::cout << "[ZMQ] image recv: " << recv_duration << " ms" << std::endl;

      // ---------- decode ----------
      t0 = Clock::now();

      std::vector<uint8_t> image_data(
          (uint8_t*)image_msg.data(),
          (uint8_t*)image_msg.data() + image_msg.size()
      );

      cv::Mat image = cv::imdecode(image_data, cv::IMREAD_COLOR);
      if (image.empty()) {
          std::cerr << "Failed to decode image from ZMQ data" << std::endl;
          return cv::Mat();
      }

      t1 = Clock::now();
      decode_duration =
          std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0).count();

      std::cout << "[ZMQ] decode: " << decode_duration << " ms" << std::endl;

      // ---------- convert ----------
      cv::Mat bgra_image;
      cv::cvtColor(image, bgra_image, cv::COLOR_BGR2BGRA);

      return bgra_image;
  } catch (const zmq::error_t &e) {
      if (e.num() != EAGAIN) {
          std::cerr << "ZMQ receive error: " << e.what() << std::endl;
      }
      return cv::Mat();
  }
}


// 清理 ZMQ 资源
void cleanup_zmq() {
  std::lock_guard<std::mutex> lock(zmq_mutex);
  if (zmq_sub_socket) {
    zmq_sub_socket->disconnect(zmq_sub_address);
    zmq_sub_socket->close();
    zmq_sub_socket.reset();
  }
  if (zmq_context) {
    zmq_context->close();
    zmq_context.reset();
  }
  std::cout << "ZMQ resources cleaned up" << std::endl;
}

std::map<OBSensorType, ob_stream_type> sensorStreamMap = {
    {OB_SENSOR_IR, OB_STREAM_IR},
    {OB_SENSOR_IR_LEFT, OB_STREAM_IR_LEFT},
    {OB_SENSOR_IR_RIGHT, OB_STREAM_IR_RIGHT}
};

bool initialize_sender() {
  int retry = 10;
  while (retry > 0 && !sender_ptr && !stop_requested.load()) {
    try {
      sender_ptr = std::unique_ptr<TCPClient>(
          new TCPClient(send_to_server, send_to_port));
      std::cout << "Attempting to connect to " << send_to_server << ":"
                << send_to_port << std::endl;
      sender_ptr->connect();
      return true;
    } catch (const TCPException &e) {
      std::cerr << "Failed to connect to server: " << e.what() << std::endl;
      sender_ptr = nullptr;
    }
    // Sleep for 1 second
    std::this_thread::sleep_for(std::chrono::seconds(1));
    retry--;
  }
  return false;
}

std::string frameTypeToString(OBFrameType type) {
    switch(type) {
        case OB_FRAME_COLOR: return "COLOR";
        case OB_FRAME_DEPTH: return "DEPTH";
        case OB_FRAME_IR: return "IR";
        case OB_FRAME_IR_LEFT: return "IR_LEFT";
        case OB_FRAME_IR_RIGHT: return "IR_RIGHT";
        case OB_FRAME_ACCEL: return "ACCEL";
        case OB_FRAME_GYRO: return "GYRO";
        case OB_FRAME_CONFIDENCE: return "CONFIDENCE";
        default: return "UNKNOWN(" + std::to_string(static_cast<int>(type)) + ")";
    }
}

// convert single ob frame to cv mat（保留原函数，实际不再使用）
cv::Mat convert_ob_frame_to_cv(std::shared_ptr<const ob::Frame> frame) {
    if(frame == nullptr) {
        return cv::Mat();
    }

    cv::Mat rstMat;
    if(frame->getType() == OB_FRAME_COLOR) {
        auto videoFrame = frame->as<const ob::VideoFrame>();
        switch(videoFrame->getFormat()) {
        case OB_FORMAT_MJPG: {
            cv::Mat rawMat(1, videoFrame->getDataSize(), CV_8UC1, videoFrame->getData());
            rstMat = cv::imdecode(rawMat, 1);
        } break;
        case OB_FORMAT_NV21: {
            cv::Mat rawMat(videoFrame->getHeight() * 3 / 2, videoFrame->getWidth(), CV_8UC1, videoFrame->getData());
            cv::cvtColor(rawMat, rstMat, cv::COLOR_YUV2BGR_NV21);
        } break;
        case OB_FORMAT_YUYV:
        case OB_FORMAT_YUY2: {
            cv::Mat rawMat(videoFrame->getHeight(), videoFrame->getWidth(), CV_8UC2, videoFrame->getData());
            cv::cvtColor(rawMat, rstMat, cv::COLOR_YUV2BGR_YUY2);
        } break;
        case OB_FORMAT_BGR: {
            cv::Mat rawMat(videoFrame->getHeight(), videoFrame->getWidth(), CV_8UC3, videoFrame->getData());
            cv::cvtColor(rawMat, rstMat, cv::COLOR_BGR2RGB);
        } break;
        case OB_FORMAT_RGB: {
            cv::Mat rawMat(videoFrame->getHeight(), videoFrame->getWidth(), CV_8UC3, videoFrame->getData());
            cv::cvtColor(rawMat, rstMat, cv::COLOR_RGB2BGR);
        } break;
        case OB_FORMAT_RGBA: {
            cv::Mat rawMat(videoFrame->getHeight(), videoFrame->getWidth(), CV_8UC4, videoFrame->getData());
            cv::cvtColor(rawMat, rstMat, cv::COLOR_RGBA2BGR);
        } break;
        case OB_FORMAT_BGRA: {
            cv::Mat rawMat(videoFrame->getHeight(), videoFrame->getWidth(), CV_8UC4, videoFrame->getData());
            cv::cvtColor(rawMat, rstMat, cv::COLOR_BGRA2RGB);
        } break;
        case OB_FORMAT_UYVY: {
            cv::Mat rawMat(videoFrame->getHeight(), videoFrame->getWidth(), CV_8UC2, videoFrame->getData());
            cv::cvtColor(rawMat, rstMat, cv::COLOR_YUV2BGR_UYVY);
        } break;
        case OB_FORMAT_I420: {
            cv::Mat rawMat(videoFrame->getHeight() * 3 / 2, videoFrame->getWidth(), CV_8UC1, videoFrame->getData());
            cv::cvtColor(rawMat, rstMat, cv::COLOR_YUV2BGR_I420);
        } break;
        case OB_FORMAT_Y8: {
            cv::Mat rawMat(videoFrame->getHeight(), videoFrame->getWidth(), CV_8UC1, videoFrame->getData());
            cv::cvtColor(rawMat, rstMat, cv::COLOR_GRAY2BGR);
        } break;
        case OB_FORMAT_Y16: {
            cv::Mat rawMat(videoFrame->getHeight(), videoFrame->getWidth(), CV_16UC1, videoFrame->getData());
            cv::Mat gray8;
            rawMat.convertTo(gray8, CV_8UC1, 255.0 / 65535.0);
            cv::cvtColor(gray8, rstMat, cv::COLOR_GRAY2BGR);
        } break;
        default:
            break;
        }
    }
    else if(frame->getType() == OB_FRAME_DEPTH) {
        auto videoFrame = frame->as<const ob::VideoFrame>();
        if(videoFrame->getFormat() == OB_FORMAT_Y16 || videoFrame->getFormat() == OB_FORMAT_Z16 || videoFrame->getFormat() == OB_FORMAT_Y12C4) {
            cv::Mat rawMat = cv::Mat(videoFrame->getHeight(), videoFrame->getWidth(), CV_16UC1, videoFrame->getData());
            float scale = videoFrame->as<ob::DepthFrame>()->getValueScale();

            cv::Mat cvtMat;
            rawMat.convertTo(cvtMat, CV_32F, scale * 0.032f);
            cv::pow(cvtMat, 0.6f, cvtMat);
            cvtMat.convertTo(cvtMat, CV_8UC1, 10);
            cv::applyColorMap(cvtMat, rstMat, cv::COLORMAP_JET);
        }
    }
    else if(frame->getType() == OB_FRAME_IR || frame->getType() == OB_FRAME_IR_LEFT || frame->getType() == OB_FRAME_IR_RIGHT) {
        auto videoFrame = frame->as<const ob::VideoFrame>();
        if(videoFrame->getFormat() == OB_FORMAT_Y16) {
            cv::Mat cvtMat;
            cv::Mat rawMat = cv::Mat(videoFrame->getHeight(), videoFrame->getWidth(), CV_16UC1, videoFrame->getData());
            rawMat.convertTo(cvtMat, CV_8UC1, 1.0 / 16.0f);
            cv::cvtColor(cvtMat, rstMat, cv::COLOR_GRAY2BGRA);
        }
        else if(videoFrame->getFormat() == OB_FORMAT_Y8) {
            cv::Mat rawMat = cv::Mat(videoFrame->getHeight(), videoFrame->getWidth(), CV_8UC1, videoFrame->getData());
            cv::cvtColor(rawMat, rstMat, cv::COLOR_GRAY2BGRA);
        }
        else if(videoFrame->getFormat() == OB_FORMAT_MJPG) {
            cv::Mat rawMat(1, videoFrame->getDataSize(), CV_8UC1, videoFrame->getData());
            rstMat = cv::imdecode(rawMat, 1);
            cv::cvtColor(rstMat, rstMat, cv::COLOR_GRAY2BGRA);
        }
    }
    else if(frame->getType() == OB_FRAME_CONFIDENCE) {
        auto videoFrame = frame->as<const ob::VideoFrame>();
        if(videoFrame->getFormat() == OB_FORMAT_Y16) {
            cv::Mat cvtMat;
            cv::Mat rawMat = cv::Mat(videoFrame->getHeight(), videoFrame->getWidth(), CV_16UC1, videoFrame->getData());
            rawMat.convertTo(cvtMat, CV_8UC1, 1.0 / 16.0f);
            cv::cvtColor(cvtMat, rstMat, cv::COLOR_GRAY2RGB);
        }
        else if(videoFrame->getFormat() == OB_FORMAT_Y8) {
            cv::Mat rawMat = cv::Mat(videoFrame->getHeight(), videoFrame->getWidth(), CV_8UC1, videoFrame->getData());
            cv::cvtColor(rawMat, rstMat, cv::COLOR_GRAY2RGB);
        }
    }
    else if(frame->getType() == OB_FRAME_ACCEL) {
        rstMat                 = cv::Mat::zeros(320, 300, CV_8UC3);
        auto        accelFrame = frame->as<ob::AccelFrame>();
        auto        value      = accelFrame->getValue();
        std::string str        = "Accel:";
        cv::putText(rstMat, str.c_str(), cv::Point(8, 60), cv::FONT_HERSHEY_DUPLEX, 0.5, cv::Scalar(255, 255, 255), 1, cv::LINE_AA);
        str = std::string(" timestamp=") + std::to_string(accelFrame->getTimeStampUs()) + "us";
        cv::putText(rstMat, str.c_str(), cv::Point(8, 100), cv::FONT_HERSHEY_DUPLEX, 0.5, cv::Scalar(255, 255, 255), 1, cv::LINE_AA);
        str = std::string(" x=") + std::to_string(value.x) + "m/s^2";
        cv::putText(rstMat, str.c_str(), cv::Point(8, 140), cv::FONT_HERSHEY_DUPLEX, 0.5, cv::Scalar(255, 255, 255), 1, cv::LINE_AA);
        str = std::string(" y=") + std::to_string(value.y) + "m/s^2";
        cv::putText(rstMat, str.c_str(), cv::Point(8, 180), cv::FONT_HERSHEY_DUPLEX, 0.5, cv::Scalar(255, 255, 255), 1, cv::LINE_AA);
        str = std::string(" z=") + std::to_string(value.z) + "m/s^2";
        cv::putText(rstMat, str.c_str(), cv::Point(8, 220), cv::FONT_HERSHEY_DUPLEX, 0.5, cv::Scalar(255, 255, 255), 1, cv::LINE_AA);
    }
    else if(frame->getType() == OB_FRAME_GYRO) {
        rstMat                = cv::Mat::zeros(320, 300, CV_8UC3);
        auto        gyroFrame = frame->as<ob::GyroFrame>();
        auto        value     = gyroFrame->getValue();
        std::string str       = "Gyro:";
        cv::putText(rstMat, str.c_str(), cv::Point(8, 60), cv::FONT_HERSHEY_DUPLEX, 0.5, cv::Scalar(255, 255, 255), 1, cv::LINE_AA);
        str = std::string(" timestamp=") + std::to_string(gyroFrame->getTimeStampUs()) + "us";
        cv::putText(rstMat, str.c_str(), cv::Point(8, 100), cv::FONT_HERSHEY_DUPLEX, 0.5, cv::Scalar(255, 255, 255), 1, cv::LINE_AA);
        str = std::string(" x=") + std::to_string(value.x) + "rad/s";
        cv::putText(rstMat, str.c_str(), cv::Point(8, 140), cv::FONT_HERSHEY_DUPLEX, 0.5, cv::Scalar(255, 255, 255), 1, cv::LINE_AA);
        str = std::string(" y=") + std::to_string(value.y) + "rad/s";
        cv::putText(rstMat, str.c_str(), cv::Point(8, 180), cv::FONT_HERSHEY_DUPLEX, 0.5, cv::Scalar(255, 255, 255), 1, cv::LINE_AA);
        str = std::string(" z=") + std::to_string(value.z) + "rad/s";
        cv::putText(rstMat, str.c_str(), cv::Point(8, 220), cv::FONT_HERSHEY_DUPLEX, 0.5, cv::Scalar(255, 255, 255), 1, cv::LINE_AA);
    }
    return rstMat;
}

// convert frameset to cv（保留原函数，实际不再使用）
cv::Mat convert_frameSet_to_cv(std::vector<std::shared_ptr<const ob::Frame>> frames) {
    cv::Mat rstMat;
    if(frames.empty()) {
        return rstMat;
    }

    std::vector<std::shared_ptr<const ob::Frame>> singleFrames;
    for(auto &frame: frames) {
        if(frame == nullptr) {
            continue;
        }

        if(!frame->is<ob::FrameSet>()) {
            singleFrames.push_back(frame);
            continue;
        }

        auto frameSet = frame->as<ob::FrameSet>();
        std::cout << "FrameSet contains " << frameSet->getCount() << " frames." << std::endl;
        for(uint32_t index = 0; index < frameSet->getCount(); index++) {
            auto subFrame = frameSet->getFrameByIndex(index);
            std::cout << "Frame type: " << frameTypeToString(subFrame->getType()) << std::endl;
            singleFrames.push_back(subFrame);
        }
    }
    std::cout << "Total frames: " << singleFrames.size() << std::endl;

    std::vector<cv::Mat> cvMats;
    for(size_t i = 0; i < singleFrames.size(); i++) {
        auto frame = singleFrames[i];
        cvMats.push_back(convert_ob_frame_to_cv(frame));
    }
    std::cout << "Total cv mats: " << cvMats.size() << std::endl;
    if(cvMats.size() > 0) {
        rstMat = cvMats[0];
        for(size_t i = 1; i < cvMats.size(); i++) {
            cv::hconcat(rstMat, cvMats[i], rstMat);
        }
    }
    std::cout << "rst mat shape: " << rstMat.rows << " x " << rstMat.cols << std::endl;
    return rstMat;
}

cv::Mat convert_frameSet_to_cv(std::shared_ptr<const ob::Frame> currentFrame) {
  std::cout << "pushFramesToView shared ptr" << std::endl;
  return convert_frameSet_to_cv(std::vector<std::shared_ptr<const ob::Frame>>{ currentFrame });
}

// Template helper for C++11 make_unique replacement
template <typename T, typename... Args>
std::unique_ptr<T> make_unique_helper(Args &&...args) {
  return std::unique_ptr<T>(new T(std::forward<Args>(args)...));
}

// Forward declarations
void handleOpenCamera(const std::vector<uint8_t> &data);
void handleCloseCamera(const std::vector<uint8_t> &data);
void startStreamingThread();
void stopStreamingThread();
void streamingThreadFunction();
void listenThreadFunction(const std::string &listen_address);

void onDataCallback(const std::string &command) {
  std::vector<uint8_t> binaryData(command.begin(), command.end());

  for (size_t i = 0; i < std::min(binaryData.size(), size_t(32)); ++i) {
    std::cout << std::hex << std::setfill('0') << std::setw(2)
              << static_cast<unsigned int>(binaryData[i]) << " ";
  }
  std::cout << std::dec << std::endl;

  if (binaryData.size() < 4) {
    std::cerr << "Data too small to contain length header" << std::endl;
    return;
  }

  uint32_t bodyLength = (static_cast<uint32_t>(binaryData[0]) << 24) |
                        (static_cast<uint32_t>(binaryData[1]) << 16) |
                        (static_cast<uint32_t>(binaryData[2]) << 8) |
                        static_cast<uint32_t>(binaryData[3]);

  if (4 + bodyLength > binaryData.size()) {
    std::cerr << "Data too small for declared body length. Expected: "
              << (4 + bodyLength) << ", got: " << binaryData.size()
              << std::endl;
    return;
  }

  std::vector<uint8_t> protocolData(binaryData.begin() + 4,
                                    binaryData.begin() + 4 + bodyLength);

  for (size_t i = 0; i < std::min(protocolData.size(), size_t(32)); ++i) {
    std::cout << std::hex << std::setfill('0') << std::setw(2)
              << static_cast<unsigned int>(protocolData[i]) << " ";
  }
  std::cout << std::dec << std::endl;

  try {
    if (protocolData.size() >= 8) {
      int32_t cmdLen = (protocolData[0]) | (protocolData[1] << 8) |
                       (protocolData[2] << 16) | (protocolData[3] << 24);
      int32_t dataLenPos = 4 + cmdLen;
      std::cout << "Command length: " << cmdLen << std::endl;
      if (static_cast<size_t>(dataLenPos + 4) <= protocolData.size()) {
        int32_t dataLen = (protocolData[dataLenPos]) |
                          (protocolData[dataLenPos + 1] << 8) |
                          (protocolData[dataLenPos + 2] << 16) |
                          (protocolData[dataLenPos + 3] << 24);
        std::cout << "Data length: " << dataLen << std::endl;
      }
    }

    NetworkDataProtocol protocol =
        NetworkDataProtocolDeserializer::deserialize(protocolData);

    std::cout << "Received protocol command: '" << protocol.command
              << "' (length: " << protocol.command.length() << ")" << std::endl;

    if (protocol.command == "OPEN_CAMERA") {
      handleOpenCamera(protocol.data);
    } else if (protocol.command == "CLOSE_CAMERA") {
      handleCloseCamera(protocol.data);
    } else {
      std::cout << "Unknown protocol command: " << protocol.command
                << std::endl;
    }
    return;
  } catch (const std::exception &e) {
    std::cout << "Failed to parse as NetworkDataProtocol: " << e.what()
              << std::endl;
  }
}

void onDisconnectCallback() {
  std::cout << "Client disconnected, stopping streaming" << std::endl;
  stopStreamingThread();
}

void listenThreadFunction(const std::string &listen_address) {
  std::cout << "Listen thread started on " << listen_address << std::endl;

  while (!stop_requested.load()) {
    try {
      server_ptr = make_unique_helper<TCPServer>(listen_address);
      server_ptr->setDataCallback(onDataCallback);
      server_ptr->setDisconnectCallback(onDisconnectCallback);
      server_ptr->start();
      std::cout << "TCPServer is listening on " << listen_address << std::endl;

      while (!stop_requested.load() && server_ptr) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
      }

      if (server_ptr) {
        server_ptr->stop();
        server_ptr = nullptr;
      }

      if (!stop_requested.load()) {
        std::cout << "Waiting for new connection..." << std::endl;
        std::this_thread::sleep_for(std::chrono::seconds(1));
      }

    } catch (const std::exception &e) {
      std::cerr << "Listen thread error: " << e.what() << std::endl;
      if (!stop_requested.load()) {
        std::this_thread::sleep_for(std::chrono::seconds(2));
      }
    }
  }

  std::cout << "Listen thread stopped" << std::endl;
}

void handle_sigint(int) {
  std::cout << "\nSIGINT received. Stopping all threads..." << std::endl;
  stop_requested.store(true);

  stopStreamingThread();

  if (server_ptr) {
    server_ptr->stop();
    server_ptr = nullptr;
  }

  cleanup_zmq();  // 清理 ZMQ 资源

  streaming_cv.notify_all();
}

inline cv::Mat slMat2cvMat(sl::Mat &input) {
  int cv_type = -1;
  switch (input.getDataType()) {
  case sl::MAT_TYPE::F32_C1:
    cv_type = CV_32FC1;
    break;
  case sl::MAT_TYPE::F32_C2:
    cv_type = CV_32FC2;
    break;
  case sl::MAT_TYPE::F32_C3:
    cv_type = CV_32FC3;
    break;
  case sl::MAT_TYPE::F32_C4:
    cv_type = CV_32FC4;
    break;
  case sl::MAT_TYPE::U8_C1:
    cv_type = CV_8UC1;
    break;
  case sl::MAT_TYPE::U8_C2:
    cv_type = CV_8UC2;
    break;
  case sl::MAT_TYPE::U8_C3:
    cv_type = CV_8UC3;
    break;
  case sl::MAT_TYPE::U8_C4:
    cv_type = CV_8UC4;
    break;
  default:
    break;
  }

  return cv::Mat(input.getHeight(), input.getWidth(), cv_type,
                 input.getPtr<sl::uchar1>(sl::MEM::CPU));
}

GstFlowReturn on_new_sample(GstAppSink *sink, gpointer user_data) {
  // (void)user_data;
  // (void)timestamp;
  GstSample *sample = gst_app_sink_pull_sample(sink);
  if (!sample)
    return GST_FLOW_ERROR;

  GstBuffer *buffer = gst_sample_get_buffer(sample);
  GstMapInfo map;
  if (gst_buffer_map(buffer, &map, GST_MAP_READ)) {
    const uint8_t *data = map.data;
    gsize size = map.size;

    if (send_enabled.load() && sender_ptr && sender_ptr->isConnected() &&
        data && size > 0) {
      try {
        std::vector<uint8_t> packet(4 + size);
        packet[0] = (size >> 24) & 0xFF;
        packet[1] = (size >> 16) & 0xFF;
        packet[2] = (size >> 8) & 0xFF;
        packet[3] = (size)&0xFF;
        std::copy(data, data + size, packet.begin() + 4);

        sender_ptr->sendData(packet);
      } catch (const TCPException &e) {
        std::cerr << "TCP error in on_new_sample: " << e.what() << std::endl;
        streaming_active.store(false);
      } catch (const std::exception &e) {
        std::cerr << "Unexpected error in on_new_sample: " << e.what()
                  << std::endl;
        streaming_active.store(false);
      }
    }

    gst_buffer_unmap(buffer, &map);
  }

  if (buffer) {
    GstClockTime timestamp = GST_BUFFER_PTS(buffer);
  }

  gst_sample_unref(sample);
  return GST_FLOW_OK;
}

void handleOpenCamera(const std::vector<uint8_t> &data) {
  std::cout << "Handling OPEN_CAMERA command" << std::endl;

  try {
    CameraRequestData cameraConfig =
        CameraRequestDeserializer::deserialize(data);

    std::cout << "Camera config - Width: " << cameraConfig.width
              << ", Height: " << cameraConfig.height
              << ", FPS: " << cameraConfig.fps
              << ", Bitrate: " << cameraConfig.bitrate
              << ", IP: " << cameraConfig.ip << ", Port: " << cameraConfig.port
              << ", type: " << cameraConfig.camera << std::endl;

    // 支持 ZMQ 作为数据源类型
    if (cameraConfig.camera != "ZMQ") {
      std::cout << "Unsupported camera type: " << cameraConfig.camera
                << ". Supported types: 'ZMQ' or 'Orbbec'" << std::endl;
      return;
    }

    {
      std::lock_guard<std::mutex> lock(config_mutex);
      current_camera_config = cameraConfig;
    }

    send_to_server = cameraConfig.ip;
    send_to_port = cameraConfig.port;

    std::cout << "Updated sender target to " << send_to_server << ":"
              << send_to_port << std::endl;

    startStreamingThread();

  } catch (const std::exception &e) {
    std::cerr << "Failed to parse camera config: " << e.what() << std::endl;
    if (!send_to_server.empty() && send_to_port > 0) {
      startStreamingThread();
    } else {
      std::cerr
          << "No valid server configuration available, cannot start streaming"
          << std::endl;
    }
  }
}

void handleCloseCamera(const std::vector<uint8_t> &data) {
  (void)data;
  std::cout << "Handling CLOSE_CAMERA command" << std::endl;
  stopStreamingThread();
}

void startStreamingThread() {
  std::lock_guard<std::mutex> lock(streaming_mutex);
  if (streaming_thread && streaming_thread->joinable()) {
    std::cout << "Streaming thread already running" << std::endl;
    return;
  }

  streaming_active.store(true);
  streaming_thread = make_unique_helper<std::thread>(streamingThreadFunction);
  std::cout << "Started streaming thread" << std::endl;
}

void stopStreamingThread() {
  std::lock_guard<std::mutex> lock(streaming_mutex);

  streaming_active.store(false);
  encoding_enabled.store(false);
  send_enabled.store(false);

  if (sender_ptr && sender_ptr->isConnected()) {
    sender_ptr->disconnect();
  }
  sender_ptr = nullptr;

  if (streaming_thread && streaming_thread->joinable()) {
    streaming_cv.notify_all();
    streaming_thread->join();
    streaming_thread = nullptr;
    std::cout << "Stopped streaming thread" << std::endl;
  }
}

std::string buildPipelineString(const CameraRequestData &config,
                                bool preview_enabled) {
  std::string pipeline_str = "appsrc name=mysource is-live=true format=time ";

  pipeline_str +=
      "caps=video/x-raw,format=BGRA,width=" + std::to_string(config.width) +
      ",height=" + std::to_string(config.height) +
      ",framerate=" + std::to_string(config.fps) + "/1 ! ";

  pipeline_str += "videoconvert ! nvvidconv ! "
                  "video/x-raw(memory:NVMM),format=NV12 ! tee name=t ";

  std::string encoder = config.enableMvHevc ? "nvv4l2h265enc" : "nvv4l2h264enc";
  std::string parser = config.enableMvHevc ? "h265parse" : "h264parse";

  pipeline_str +=
      "t. ! queue ! " + encoder + " maxperf-enable=1 insert-sps-pps=true ";
  pipeline_str +=
      "idrinterval=15 bitrate=" + std::to_string(config.bitrate) + " ! ";
  pipeline_str +=
      parser + " ! appsink name=mysink emit-signals=true sync=false ";

  if (preview_enabled) {
    pipeline_str +=
        "t. ! queue ! nvvidconv ! videoconvert ! autovideosink sync=false ";
  }

  return pipeline_str;
}

int main(int argc, char *argv[]) {
  gst_init(&argc, &argv);
  signal(SIGINT, handle_sigint);

  bool preview_enabled_local = false;
  bool listen_enabled = false;
  bool send_enabled_mode = false;
  std::string listen_address = "";

  // 解析命令行参数（添加 ZMQ 相关参数）
  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    if (arg == "--preview") {
      preview_enabled_local = true;
    } else if (arg == "--listen" && i + 1 < argc) {
      listen_enabled = true;
      listen_address = argv[++i];
    } else if (arg == "--send") {
      send_enabled_mode = true;
    } else if (arg == "--server" && i + 1 < argc) {
      send_to_server = argv[++i];
    } else if (arg == "--port" && i + 1 < argc) {
      send_to_port = std::stoi(argv[++i]);
    } else if (arg == "--zmq-addr" && i + 1 < argc) {  // ZMQ 订阅地址
      zmq_sub_address = argv[++i];
    } else if (arg == "--zmq-topic" && i + 1 < argc) {  // ZMQ 主题
      zmq_topic = argv[++i];
    } else if (arg == "--help") {
      std::cout << "Usage: " << argv[0] << " [options]\n";
      std::cout << "Options:\n";
      std::cout << "  --preview        Enable video preview\n";
      std::cout << "  --listen ADDR    Listen to control commands on address (IP:PORT)\n";
      std::cout << "  --send           Send video stream directly to server\n";
      std::cout << "  --server IP      Server IP address\n";
      std::cout << "  --port PORT      Server port\n";
      std::cout << "  --zmq-addr ADDR  ZMQ subscriber address (default: tcp://127.0.0.1:5300)\n";
      std::cout << "  --zmq-topic TOPIC ZMQ subscription topic (default: all)\n";
      std::cout << "  --help           Show this help message\n";
      return 0;
    }
  }

  if (!listen_enabled && !send_enabled_mode) {
    std::cerr << "Error: Either --listen or --send option is required"
              << std::endl;
    std::cerr << "Use --help to see usage options" << std::endl;
    return -1;
  }

  if (send_enabled_mode && (send_to_server.empty() || send_to_port == 0)) {
    std::cerr << "Error: --send mode requires both --server and --port options"
              << std::endl;
    std::cerr << "Use --help to see usage options" << std::endl;
    return -1;
  }

  // 初始化 ZMQ（两种模式都需要）
  if (!init_zmq_subscriber()) {
    std::cerr << "Failed to initialize ZMQ subscriber" << std::endl;
    return -1;
  }

  if (send_enabled_mode) {
    std::cout << "Starting direct video streaming to " << send_to_server << ":"
              << send_to_port << "..." << std::endl;

    preview_enabled.store(preview_enabled_local);

    {
      std::lock_guard<std::mutex> lock(config_mutex);
      current_camera_config.width = 1920;  // 默认宽度（可根据实际图片调整）
      current_camera_config.height = 1080; // 默认高度（可根据实际图片调整）
      current_camera_config.fps = 30;      // 默认帧率
      current_camera_config.bitrate = 4000000;
      current_camera_config.enableMvHevc = 0;
      current_camera_config.renderMode = 0;
      current_camera_config.camera = "ZMQ";  // 指定 ZMQ 作为数据源
      current_camera_config.ip = send_to_server;
      current_camera_config.port = send_to_port;
    }

    startStreamingThread();

    std::cout << "Streaming started. Press Ctrl+C to stop." << std::endl;

    while (!stop_requested.load()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
  } else if (listen_enabled) {
    std::cout << "Starting threaded video streaming server..." << std::endl;

    preview_enabled.store(preview_enabled_local);

    listen_thread =
        make_unique_helper<std::thread>(listenThreadFunction, listen_address);

    std::cout << "Server started. Press Ctrl+C to stop." << std::endl;

    while (!stop_requested.load()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    if (listen_thread && listen_thread->joinable()) {
      listen_thread->join();
    }
  }

  std::cout << "Shutting down..." << std::endl;

  cleanup_zmq();  // 清理 ZMQ 资源
  stopStreamingThread();

  std::cout << "All threads stopped. Exiting." << std::endl;
  return 0;
}

void streamingThreadFunction() {
  std::cout << "Streaming thread started" << std::endl;

  try {
    // 初始化 sender
    if (!initialize_sender()) {
      std::cerr << "Failed to initialize sender, streaming thread stopping"
                << std::endl;
      return;
    }

    encoding_enabled.store(true);
    send_enabled.store(true);

    // 获取配置
    CameraRequestData config;
    {
      std::lock_guard<std::mutex> lock(config_mutex);
      config = current_camera_config;
    }

    // 构建 GStreamer pipeline
    std::string pipeline_str;
    if (config.width > 0 && config.height > 0) {
      pipeline_str = buildPipelineString(config, preview_enabled.load());
      std::cout << "Pipeline from command: " << pipeline_str << std::endl;
    } else {
      // 默认 pipeline
      if (preview_enabled.load()) {
        pipeline_str =
            "appsrc name=mysource is-live=true format=time "
            "caps=video/x-raw,format=BGRA,width=1920,height=1080,framerate=30/1 "
            "! "
            "videoconvert ! nvvidconv ! video/x-raw(memory:NVMM),format=NV12 ! "
            "tee name=t "
            "t. ! queue ! nvv4l2h264enc maxperf-enable=1 insert-sps-pps=true "
            "idrinterval=15 bitrate=4000000 ! h264parse ! appsink name=mysink "
            "emit-signals=true sync=false "
            "t. ! queue ! nvvidconv ! videoconvert ! autovideosink sync=false ";
      } else {
        pipeline_str =
            "appsrc name=mysource is-live=true format=time "
            "caps=video/x-raw,format=BGRA,width=1920,height=1080,framerate=30/1 "
            "! "
            "videoconvert ! nvvidconv ! video/x-raw(memory:NVMM),format=NV12 ! "
            "tee name=t "
            "t. ! queue ! nvv4l2h264enc maxperf-enable=1 insert-sps-pps=true "
            "idrinterval=15 bitrate=4000000 ! h264parse ! appsink name=mysink "
            "emit-signals=true sync=false ";
      }
    }

    // 启动 GStreamer pipeline
    GError *error = nullptr;
    std::cout << "Pipeline: " << pipeline_str << std::endl;
    GstElement *pipeline = gst_parse_launch(pipeline_str.c_str(), &error);
    if (!pipeline) {
      std::cerr << "Failed to create pipeline in streaming thread: "
                << error->message << std::endl;
      g_clear_error(&error);
      return;
    }

    GstElement *appsrc = gst_bin_get_by_name(GST_BIN(pipeline), "mysource");
    GstElement *appsink = gst_bin_get_by_name(GST_BIN(pipeline), "mysink");

    g_signal_connect(appsink, "new-sample", G_CALLBACK(on_new_sample), nullptr);
    gst_element_set_state(pipeline, GST_STATE_PLAYING);

    int frame_id = 0;
    std::cout << "Starting ZMQ image receive loop..." << std::endl;

    while (streaming_active.load() && !stop_requested.load()) {
      // 从 ZMQ 接收图片
      auto receive_start = std::chrono::high_resolution_clock::now();
      cv::Mat cv_image = receive_image_from_zmq();
      auto receive_end = std::chrono::high_resolution_clock::now();
      auto receive_duration = std::chrono::duration_cast<std::chrono::milliseconds>(receive_end - receive_start).count();
      
      if (!cv_image.empty()) {
        auto receive_end_ms = std::chrono::duration_cast<std::chrono::milliseconds>(receive_end.time_since_epoch()).count();
        std::cout << "[" << std::chrono::system_clock::now().time_since_epoch().count() / 1000000 
                  << "ms] Received image from ZMQ, receive_end: " << receive_end_ms << "ms, processing time: " 
                  << receive_duration << "ms" << std::endl;
      }
      // 计算1s内的平均帧率
      // INSERT_YOUR_CODE
      static int frames_count = 0;
      static auto last_fps_time = std::chrono::high_resolution_clock::now();
      static double fps = 0.0;

      frames_count++;
      auto now = std::chrono::high_resolution_clock::now();
      auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(now - last_fps_time).count();
      if (elapsed_ms >= 1000) {
        fps = frames_count * 1000.0 / elapsed_ms;
        std::cout << "[FPS] Current average: " << fps << " frames/sec (" << frames_count << " frames in " << elapsed_ms << " ms)" << std::endl;
        frames_count = 0;
        last_fps_time = now;
      }
      
      if (!cv_image.empty()) {
        // 检查图片尺寸是否与配置一致，不一致则调整
        cv::Mat resized_image;
        auto resize_start = std::chrono::high_resolution_clock::now();
        if (cv_image.cols != config.width || cv_image.rows != config.height) {
          cv::resize(cv_image, resized_image, cv::Size(config.width, config.height));
        } else {
          resized_image = cv_image;
        }
        auto resize_end = std::chrono::high_resolution_clock::now();
        auto resize_duration = std::chrono::duration_cast<std::chrono::milliseconds>(resize_end - resize_start).count();
        std::cout << "[" << std::chrono::system_clock::now().time_since_epoch().count() / 1000000 
                  << "ms] Resized image, resize_duration: " << resize_duration << "ms" << std::endl;

        if (encoding_enabled.load()) {
          // 创建 GStreamer buffer
          GstBuffer *buffer = gst_buffer_new_allocate(
              nullptr, resized_image.total() * resized_image.elemSize(), nullptr);
          GstMapInfo map;
          gst_buffer_map(buffer, &map, GST_MAP_WRITE);
          
          // 复制图片数据到 buffer
          auto copy_start = std::chrono::high_resolution_clock::now();
          memcpy(map.data, resized_image.data,
                 resized_image.total() * resized_image.elemSize());
          auto copy_end = std::chrono::high_resolution_clock::now();
          auto copy_duration = std::chrono::duration_cast<std::chrono::milliseconds>(copy_end - copy_start).count();
          std::cout << "[" << std::chrono::system_clock::now().time_since_epoch().count() / 1000000 
                    << "ms] Copied image data to buffer, copy_duration: " << copy_duration << "ms" << std::endl;
          gst_buffer_unmap(buffer, &map);

          // 设置时间戳
          GST_BUFFER_PTS(buffer) =
              gst_util_uint64_scale(frame_id, GST_SECOND, config.fps);
          GST_BUFFER_DURATION(buffer) =
              gst_util_uint64_scale(1, GST_SECOND, config.fps);
          
          // 推送 buffer 到 appsrc
          auto push_start = std::chrono::high_resolution_clock::now();
          gst_app_src_push_buffer(GST_APP_SRC(appsrc), buffer);
          auto push_end = std::chrono::high_resolution_clock::now();
          auto push_duration = std::chrono::duration_cast<std::chrono::milliseconds>(push_end - push_start).count();
          std::cout << "[" << std::chrono::system_clock::now().time_since_epoch().count() / 1000000 
                    << "ms] Pushed buffer to appsrc, push_duration: " << push_duration << "ms" << std::endl;

          frame_id++;
          if (frame_id % 30 == 0) {  // 每 30 帧打印一次状态
            std::cout << "Processed " << frame_id << " frames, last image size: " 
                      << cv_image.cols << "x" << cv_image.rows << std::endl;
          }
        }
      } else {
        std::cout << "No image received, sleeping for 10 ms" << std::endl;
        // 没有接收到图片，短暂休眠
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
      }
    }

    std::cout << "Streaming loop ended, cleaning up..." << std::endl;

    // 清理 GStreamer 资源
    gst_app_src_end_of_stream(GST_APP_SRC(appsrc));
    gst_element_set_state(pipeline, GST_STATE_NULL);
    gst_object_unref(appsrc);
    gst_object_unref(appsink);
    gst_object_unref(pipeline);

  } catch (const std::exception &e) {
    std::cerr << "Streaming thread error: " << e.what() << std::endl;
  }

  std::cout << "Streaming thread finished" << std::endl;
}