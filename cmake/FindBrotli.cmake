# Simplified FindBrotli.cmake to handle pre-built static brotli
set(_brotli_names_common libbrotlicommon.a)
set(_brotli_names_enc libbrotlienc.a)
set(_brotli_names_dec libbrotlidec.a)

# Use the root if provided by the user script
if(Brotli_ROOT)
    set(_brotli_search_path ${Brotli_ROOT})
elseif(CMAKE_PREFIX_PATH)
    set(_brotli_search_path ${CMAKE_PREFIX_PATH})
endif()

# We MUST find the exact files we want
find_path(BROTLI_INCLUDE_DIR NAMES brotli/decode.h HINTS ${_brotli_search_path} PATH_SUFFIXES include NO_DEFAULT_PATH)
find_library(BROTLI_COMMON_LIBRARY NAMES ${_brotli_names_common} HINTS ${_brotli_search_path} PATH_SUFFIXES lib NO_DEFAULT_PATH)
find_library(BROTLI_ENCODER_LIBRARY NAMES ${_brotli_names_enc} HINTS ${_brotli_search_path} PATH_SUFFIXES lib NO_DEFAULT_PATH)
find_library(BROTLI_DECODER_LIBRARY NAMES ${_brotli_names_dec} HINTS ${_brotli_search_path} PATH_SUFFIXES lib NO_DEFAULT_PATH)

set(BROTLI_LIBRARIES ${BROTLI_COMMON_LIBRARY} ${BROTLI_ENCODER_LIBRARY} ${BROTLI_DECODER_LIBRARY})
set(BROTLI_INCLUDE_DIRS ${BROTLI_INCLUDE_DIR})

include(FindPackageHandleStandardArgs)
find_package_handle_standard_args(Brotli DEFAULT_MSG BROTLI_COMMON_LIBRARY BROTLI_ENCODER_LIBRARY BROTLI_DECODER_LIBRARY BROTLI_INCLUDE_DIR)

if(Brotli_FOUND)
    # Define IMPORTED targets as STATIC
    if(NOT TARGET Brotli::common)
        add_library(Brotli::common STATIC IMPORTED GLOBAL)
        set_target_properties(Brotli::common PROPERTIES IMPORTED_LOCATION "${BROTLI_COMMON_LIBRARY}" INTERFACE_INCLUDE_DIRECTORIES "${BROTLI_INCLUDE_DIR}")
    endif()
    if(NOT TARGET Brotli::encoder)
        add_library(Brotli::encoder STATIC IMPORTED GLOBAL)
        set_target_properties(Brotli::encoder PROPERTIES IMPORTED_LOCATION "${BROTLI_ENCODER_LIBRARY}" INTERFACE_INCLUDE_DIRECTORIES "${BROTLI_INCLUDE_DIR}" INTERFACE_LINK_LIBRARIES Brotli::common)
    endif()
    if(NOT TARGET Brotli::decoder)
        add_library(Brotli::decoder STATIC IMPORTED GLOBAL)
        set_target_properties(Brotli::decoder PROPERTIES IMPORTED_LOCATION "${BROTLI_DECODER_LIBRARY}" INTERFACE_INCLUDE_DIRECTORIES "${BROTLI_INCLUDE_DIR}" INTERFACE_LINK_LIBRARIES Brotli::common)
    endif()
    
    # Map raw names if they aren't targets yet
    if(NOT TARGET brotlicommon)
        add_library(brotlicommon ALIAS Brotli::common)
    endif()
    if(NOT TARGET brotlienc)
        add_library(brotlienc ALIAS Brotli::encoder)
    endif()
    if(NOT TARGET brotlidec)
        add_library(brotlidec ALIAS Brotli::decoder)
    endif()
endif()
