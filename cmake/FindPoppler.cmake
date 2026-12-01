# Try to find poppler-cpp
# Once done, this will define
#
# POPPLER_FOUND         - system has poppler-cpp
# POPPLER_INCLUDE_DIRS  - the poppler-cpp include directories
# POPPLER_LIBRARIES     - libraries needed to use poppler-cpp
#
# and the following imported target
#
# POPPLER::POPPLER

find_package(PkgConfig)
pkg_check_modules(PC_POPPLER QUIET poppler-cpp)
set(POPPLER_VERSION ${PC_POPPLER_VERSION})

find_path(POPPLER_INCLUDE_DIR
  NAMES poppler-document.h
  HINTS ${POPPLER_ROOT} ${PC_POPPLER_INCLUDEDIR} ${PC_POPPLER_INCLUDE_DIRS}
  PATH_SUFFIXES poppler/cpp)

find_library(POPPLER_LIBRARY
  NAMES poppler-cpp
  HINTS ${POPPLER_ROOT} ${PC_POPPLER_LIBDIR} ${PC_POPPLER_LIBRARY_DIRS}
  PATH_SUFFIXES ${CMAKE_INSTALL_LIBDIR})

include(FindPackageHandleStandardArgs)
find_package_handle_standard_args(Poppler
  REQUIRED_VARS POPPLER_INCLUDE_DIR POPPLER_LIBRARY
  VERSION_VAR POPPLER_VERSION)
mark_as_advanced(POPPLER_INCLUDE_DIR POPPLER_LIBRARY)

if (POPPLER_FOUND AND NOT TARGET POPPLER::POPPLER)
  add_library(POPPLER::POPPLER UNKNOWN IMPORTED)
  set_target_properties(POPPLER::POPPLER PROPERTIES
    IMPORTED_LOCATION "${POPPLER_LIBRARY}"
    INTERFACE_INCLUDE_DIRECTORIES "${POPPLER_INCLUDE_DIR}")
endif()

set(POPPLER_INCLUDE_DIRS ${POPPLER_INCLUDE_DIR})
set(POPPLER_LIBRARIES ${POPPLER_LIBRARY})
unset(POPPLER_INCLUDE_DIR)
unset(POPPLER_LIBRARY)
