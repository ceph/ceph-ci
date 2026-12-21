JAEGER DISTRIBUTED TRACING
==========================

Ceph tracing is now based on OpenTelemetry. Ceph creates OpenTelemetry
spans and uses a Jaeger exporter to send them to a Jaeger agent. Jaeger
remains the easiest way to collect and inspect Ceph traces during
development.

The older blkin tracing is still present while the OpenTelemetry
migration is completed; see :doc:`../blkin`.

BASIC ARCHITECTURE AND TERMINOLOGY
----------------------------------

refer to the `Ceph Tracing documentation <../../../jaegertracing/#basic-architecture-and-terminology>`_


HOW TO GET STARTED USING TRACING?
---------------------------------

Enabling jaegertracing with Ceph needs deploying the Jaeger daemon + compiling
Ceph with Jaeger, orchestrated to be used in vstart cluster for developers, this
uses a jaeger `all-in-one docker
<https://www.jaegertracing.io/docs/2.17/getting-started/#all-in-one>`_ while this
isn't recommended for production, it is useful for testing purposes. Let's look at all the
steps needed:

  1. Update system with Jaeger dependencies, using install-deps::

  $ WITH_JAEGER=true ./install-deps.sh

2. Build Ceph with tracing support
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Build Ceph with ``WITH_JAEGER`` enabled.

For an existing build directory::

  $ cd build
  $ cmake -DWITH_JAEGER=ON ..
  $ ninja

For a fresh build using ``do_cmake.sh``::

  $ ./do_cmake.sh -DWITH_JAEGER=ON
  $ ninja -C build vstart

3. Start Jaeger
^^^^^^^^^^^^^^^

  3. After successful compiling, start a vstart cluster with `--jaeger` which
  will deploy `jaeger all-in-one <https://www.jaegertracing.io/docs/1.20/getting-started/#all-in-one>`_
  using container deployment services(docker/podman)::

  $ MON=1 MGR=0 OSD=1 ../src/vstart.sh --jaeger

  if the deployment is unsuccessful, you can deploy `all-in-one
  <https://www.jaegertracing.io/docs/1.20/getting-started/#all-in-one>`_
  service manually and start vstart cluster without jaeger as well.


  4. Test the traces using rados-bench write::

  $ bin/rados -p test bench 5 write --no-cleanup

Then open the Jaeger UI and look for Ceph services such as the traced daemon's
service name.

PRACTICAL NOTES
---------------

- Tracing code compiles to no-op behavior when Ceph is built without
  ``WITH_JAEGER=ON``.
- Cross-daemon child spans depend on serialized OpenTelemetry span context. This
  is relevant when reading or extending tracing code, because the parent-child
  relationship across message boundaries is reconstructed from the propagated
  span context rather than from an in-memory span pointer.
- For cluster-wide or cephadm-managed tracing deployments, see
  :doc:`../../../jaegertracing/index`.

TRACES IN RBD (LIBRBD)
----------------------

RBD (RADOS Block Device) supports OpenTelemetry tracing for I/O operations when
tracing is enabled. By default, only selected operations are traced to minimize
performance overhead.

RBD_OTEL_TRACE_ALL CONFIGURATION
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

To enable comprehensive tracing of all RBD I/O operations, use the
``rbd_otel_trace_all`` configuration option:

.. prompt:: bash $

   ceph config set client rbd_otel_trace_all true

When ``rbd_otel_trace_all`` is enabled, OpenTelemetry trace spans are created
for every RBD I/O operation, including:

- Read operations
- Write operations
- Discard/trim operations
- Flush operations
- Write-zeroes operations
- Compare-and-write operations

This provides detailed visibility into RBD performance and I/O patterns, but may
introduce additional overhead. It is recommended for debugging and performance
analysis rather than production use.

.. note::

   The ``rbd_otel_trace_all`` setting is a client-side configuration that
   affects librbd behavior. It should be set on clients performing RBD I/O
   operations (e.g., VMs, containers, or applications using librbd).

RBD traces can be found under the service name of the client application in the
Jaeger UI. Each trace includes operation details such as offset, length, and
timing information.

.. seealso::

   `using-jaeger-cpp-client-for-distributed-tracing-in-ceph <https://medium.com/@deepikaupadhyay/using-jaeger-cpp-client-for-distributed-tracing-in-ceph-8b1f4906ca2>`_