set(_zstd_names libzstd.a)

# Explicitly use the root if provided
if(zstd_ROOT)
    set(_zstd_search_path ${zstd_ROOT})
elseif(CMAKE_PREFIX_PATH)
    set(_zstd_search_path ${CMAKE_PREFIX_PATH})
endif()

find_path(ZSTD_INCLUDE_DIR NAMES zstd.h HINTS ${_zstd_search_path} PATH_SUFFIXES include NO_DEFAULT_PATH)
find_library(ZSTD_LIBRARY NAMES ${_zstd_names} HINTS ${_zstd_search_path} PATH_SUFFIXES lib NO_DEFAULT_PATH)

include(FindPackageHandleStandardArgs)
find_package_handle_standard_args(zstd DEFAULT_MSG ZSTD_LIBRARY ZSTD_INCLUDE_DIR)

if(zstd_FOUND)
    if(NOT TARGET zstd::libzstd_static)
        add_library(zstd::libzstd_static UNKNOWN IMPORTED)
        set_target_properties(zstd::libzstd_static PROPERTIES
            IMPORTED_LOCATION "${ZSTD_LIBRARY}"
            INTERFACE_INCLUDE_DIRECTORIES "${ZSTD_INCLUDE_DIR}"
        )
    endif()
endif()
