add_library(hudi_src OBJECT hudi_extension.cpp hudi_table.cpp hudi_avro.cpp hudi_scan.cpp hudi_metadata.cpp hudi_log.cpp hudi_storage.cpp catalog/table_catalog_registry.cpp catalog/directory_catalog.cpp catalog/polaris_catalog.cpp hudi_multi_file_reader.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:hudi_src>
    PARENT_SCOPE)
