cmake_minimum_required(VERSION 3.5...3.29)

set(TARGET_NAME hudi)
project(${TARGET_NAME})

set(CMAKE_CXX_STANDARD 17 CACHE STRING "C++ standard")
set(CMAKE_CXX_STANDARD_REQUIRED True)

set(EXTENSION_NAME ${TARGET_NAME}_extension)
include_directories(src/include)

add_subdirectory(src)

add_library(${EXTENSION_NAME} STATIC ${ALL_OBJECT_FILES})
build_loadable_extension(${TARGET_NAME} "-warnings" ${ALL_OBJECT_FILES})
