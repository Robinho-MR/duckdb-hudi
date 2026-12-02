add_library(hudi_src OBJECT hudi_extension.cpp hudi_table.cpp hudi_avro.cpp hudi_scan.cpp hudi_metadata.cpp hudi_log.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:hudi_src>
    PARENT_SCOPE)
