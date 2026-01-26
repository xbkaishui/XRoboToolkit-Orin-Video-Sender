cmake_minimum_required(VERSION 3.10)
project(OrinVideoSender VERSION 1.0 LANGUAGES CXX)

# Set C++ standard
set(CMAKE_CXX_STANDARD 11)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Compiler flags
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wall -Wextra -O2 -g")
set(CMAKE_CXX_FLAGS_DEBUG "${CMAKE_CXX_FLAGS_DEBUG} -DDEBUG -g3 -O0")

# Source files
set(SRCS
    # main_orbbec_tcp.cpp
    main_mujoco_zmq.cpp
)


set(CMAKE_CXX_STANDARD 14)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)


# set(SRCS
#     main_zed_tcp.cpp
# )


# add utils
# add_subdirectory(utils)

# set orbbec sdk dir
set(OrbbecSDK_DIR /opt/OrbbecSDK_v2.6.3/lib)
find_package(OrbbecSDK REQUIRED)

# Include directories
include_directories(
    ${CMAKE_SOURCE_DIR}/asio-1.30.2/include
    /usr/local/zed/include
    /usr/include/opencv4
    /usr/local/cuda/include
)

# Find required packages
find_package(PkgConfig REQUIRED)

# GStreamer
pkg_check_modules(GSTREAMER REQUIRED gstreamer-1.0 gstreamer-app-1.0 glib-2.0)
if(GSTREAMER_FOUND)
    include_directories(${GSTREAMER_INCLUDE_DIRS})
    link_directories(${GSTREAMER_LIBRARY_DIRS})
endif()

# ZMQ
pkg_check_modules(ZMQ libzmq)
if(ZMQ_FOUND)
    include_directories(${ZMQ_INCLUDE_DIRS})
    link_directories(${ZMQ_LIBRARY_DIRS})
endif()

# FFmpeg
pkg_check_modules(FFMPEG REQUIRED)
if(FFMPEG_FOUND)
    include_directories(${FFMPEG_INCLUDE_DIRS})
    link_directories(${FFMPEG_LIBRARY_DIRS})
endif()

# OpenCV
find_package(OpenCV REQUIRED COMPONENTS core imgproc videoio imgcodecs)
if(OpenCV_FOUND)
    include_directories(${OpenCV_INCLUDE_DIRS})
endif()

# CUDA
find_package(CUDA REQUIRED)
if(CUDA_FOUND)
    include_directories(${CUDA_INCLUDE_DIRS})
    link_directories(${CUDA_TOOLKIT_ROOT_DIR}/lib64)
endif()

# Link directories
link_directories(
    /usr/local/zed/lib
    /usr/local/ffmpeg/lib
    /lib/aarch64-linux-gnu/
    /usr/local/cuda/lib64
)

# Create executable
add_executable(${PROJECT_NAME} ${SRCS})

# Link libraries
# FFmpeg libraries (must come first to avoid conflicts)
target_link_libraries(${PROJECT_NAME}
    ${FFMPEG_LIBRARIES}
)

# Core libraries
target_link_libraries(${PROJECT_NAME}
    sl_zed
    cuda
    cudart
    ${OpenCV_LIBS}
    ssl
    crypto
    pthread
    stdc++
)

# GStreamer libraries
target_link_libraries(${PROJECT_NAME}
    ${GSTREAMER_LIBRARIES}
)

# ZMQ library (optional)
if(ZMQ_FOUND)
    target_link_libraries(${PROJECT_NAME}
        ${ZMQ_LIBRARIES}
    )
endif()

# link orbbec sdk
target_link_libraries(${PROJECT_NAME} ob::OrbbecSDK)

# Optional: build main_mujoco_zmq as a separate executable so you can
# compile/run it independently with `cmake --build . --target main_mujoco_zmq`.
if(EXISTS ${CMAKE_SOURCE_DIR}/main_mujoco_zmq.cpp)
    add_executable(main_mujoco_zmq ${CMAKE_SOURCE_DIR}/main_mujoco_zmq.cpp)

    # Link the same libraries used for the main project.
    target_link_libraries(main_mujoco_zmq
        ${FFMPEG_LIBRARIES}
    )

    target_link_libraries(main_mujoco_zmq
        sl_zed
        cuda
        cudart
        ${OpenCV_LIBS}
        ssl
        crypto
        pthread
        stdc++
    )

    target_link_libraries(main_mujoco_zmq
        ${GSTREAMER_LIBRARIES}
    )

    if(ZMQ_FOUND)
        target_link_libraries(main_mujoco_zmq
            ${ZMQ_LIBRARIES}
        )
    endif()

    target_link_libraries(main_mujoco_zmq ob::OrbbecSDK)
endif()


# Install target
install(TARGETS ${PROJECT_NAME}
    RUNTIME DESTINATION /usr/local/bin
)

# Print configuration summary
message(STATUS "")
message(STATUS "====== Configuration Summary ======")
message(STATUS "Project: ${PROJECT_NAME}")
message(STATUS "C++ Standard: C++${CMAKE_CXX_STANDARD}")
message(STATUS "Build Type: ${CMAKE_BUILD_TYPE}")
message(STATUS "GStreamer Found: ${GSTREAMER_FOUND}")
message(STATUS "ZMQ Found: ${ZMQ_FOUND}")
message(STATUS "FFmpeg Found: ${FFMPEG_FOUND}")
message(STATUS "OpenCV Version: ${OpenCV_VERSION}")
message(STATUS "CUDA Version: ${CUDA_VERSION_STRING}")
message(STATUS "===================================")
message(STATUS "")
