add_library(ceph_qos_internal STATIC
  Controller.cc)

add_executable(ceph-qos
  ceph_qos.cc)
target_link_libraries(ceph-qos
  ceph_qos_internal
  libneorados
  librados
  cls_lock_client
  global
  ${ALLOC_LIBS})
install(TARGETS ceph-qos
  DESTINATION ${CMAKE_INSTALL_BINDIR})
