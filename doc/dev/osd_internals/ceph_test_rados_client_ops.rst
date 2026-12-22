=====================================================
ceph_test_rados_client_ops: The Requests of Clients
=====================================================

``ceph_test_rados_client_ops`` sends the requests that RGW, CephFS and RBD
send, and checks every reply against a model of the OSD. It is meant to run
while OSDs fail, connections break and errors are injected.

The other two RADOS model tests have a small number of operations of their
own. Clients combine ops in many more ways: a guard, a class method, xattrs,
omap and data in one vector, with a truncate sequence number, a snapshot
context, op flags. What an OSD does with one op depends on the ones around it,
and so do most of the bugs.

========================================  ====================================
:doc:`ceph_test_rados`                    Many objects, long histories of
                                          snapshots, copies. One op at a time
                                          on an object.
``ceph_test_rados_io_sequence``           All offsets, lengths and orders of
                                          small sequences of reads and writes.
``ceph_test_rados_client_ops``            The op vectors of real clients, many
                                          at a time on the same object.
========================================  ====================================

How It Works
============

An *activity* does what one part of a client does: a put of an RGW object with
its bucket index, an RBD image with snapshots and clones, a CephFS file that is
truncated while others write to it. Activities use the class client libraries
of the clients where there are any, and build the other vectors as the clients
do. Several clients take part in one, at the same time, and some activities get
in the way of each other on purpose. ``--list-actors`` lists them.

Every vector has the name of a *shape*: its ops, in order. The report at the end
says how often each shape was sent, and how often it failed.

The Model
---------

``Model.cc`` runs an op vector on the state of one object: data, xattrs, omap,
snapshots, versions, truncate sequence number. It follows
``PrimaryLogPG::do_osd_ops()``, including what reads see after a write in the
same vector, and which results and versions a reply has.

Class methods are not modelled. ``ClsHost.cc`` implements the class API on top
of the model and loads the same ``libcls_*.so`` files that the OSDs load, so the
model runs the real methods. A bug in a class is not found, but one in what the
OSD makes of its calls is.

The Checker
-----------

Ops that were in flight at the same time may take effect in any order. When no
op is in flight for an object any more, ``Checker.cc`` looks for an order that
explains all replies since the last such moment:

* The version in the reply to a write says where it belongs. Every version is
  made by one write.
* Writes of one client take effect in the order it sent them. While a pool is
  full, the client holds back those without ``FULL_TRY`` or ``FULL_FORCE``, so
  others may overtake them.
* A write that was answered before another was sent comes before it.
* A read sees all writes that were answered before it was sent. If its reply has
  a version, that is the state it must agree with. This also holds for reads from
  replicas and for direct reads from EC shards.
* A ``COPY_FROM`` returns the version of its source. That says which state of the
  source was read, and it must be one that was current while the copy ran. It
  says nothing about the order of the copy and other writes of its target.
* A read with ``ORDER_READS_WRITES`` stays in the order of the writes of its
  client.
* ``ENOENT`` comes with the last version of the PG, which is no lower than that
  of any write to the object before it. It takes an OSD that keeps this version
  when PGs merge, and that counts the writes to an erasure coded pool that are
  still on their way to the shards.
* A failed op has changed nothing.

If there is no such order the test fails and prints the replies.

Copies can go almost anywhere in the order, and many of them in one burst can
have more orders than there is time to try. Such a burst is *undecided*. It is
printed, and the object is not checked any more, but it is not a failure. The
report at the end counts them for each activity. The test fails if an activity
has more than two of them and more than 1 % of its bursts were not checked for
that reason.

Some things only the OSD knows, and the checker has to find out:

What a class method was told
  Some classes store the time, a random number or the version of the PG, or name
  an omap key after them. The model runs such a method twice, with another
  clock, other random numbers and another version. The bytes in which the two
  runs differ are those that the model made up; all others must be the same in
  the reply. In those bytes there must be a time between the start of the op and
  its reply, a version between those of the writes before and after, or
  characters of the same kind. The first reply that shows them settles them, and
  each must be the same wherever it is used. A list has the omap keys in the
  order of their names, so when a random number is in one, the checker tries a
  few others. The clocks of the hosts have to agree to within 0.3 seconds.

When an op ran
  A lock expires, a pending entry times out: what a class method does may depend
  on when it ran, and an op may wait a long time for its PG. The checker tries
  the start of the op, its end, the moment at which the reply would change, and
  a few in between. Time does not go back from one version to the next.

Whether a write got in
  A client that is blocklisted does not learn what became of its last writes.
  Once the OSD has answered another client that knows of the blocklisting, it
  must refuse all of them.

Whether a clone is gone
  An OSD removes the clone of a deleted snapshot when it gets to it. If the
  object is deleted before that, a whiteout stays, with its version and the
  sequence number of the snapset. If it is deleted later, nothing is left. An
  OSD that does not know yet that the snapshot was deleted even makes a new
  clone for it.

Whether a copy came first
  The version of a ``COPY_FROM`` does not say whether it ran before or after a
  write that another client had in flight at the same time.

When the replies fit more than one of these, the object is read back at once,
and the checker looks for the one that fits what is there.

Now and then, and at the end, everything about an object is read back: size,
version, mtime, data, xattrs, omap, the list of its clones, and one snapshot of
each.

Usage
=====

::

   ceph osd pool create test 8
   ceph_test_rados_client_ops --pool test --runtime 300

.. program:: ceph_test_rados_client_ops

.. option:: --pool <pool>

   The pool for data objects: replicated, or erasure coded with overwrites.

.. option:: --meta-pool <pool>

   The pool for objects with omap, such as bucket indexes and image headers. The
   default is ``--pool``. An erasure coded pool without
   ``allow_ec_optimizations`` has no omap: without this option only the
   activities that need none run.

.. option:: --runtime <seconds>

   How long to start new activities. Those that run are finished, and all
   objects deleted.

.. option:: --actors <name>[,<name>...]

   Only these activities. Those with a weight of 0 run only when they are named
   here. One is ``full-pool``: it makes a pool, gives it a quota, checks what
   happens when the pool is full, and deletes it (``mon allow pool delete``).
   Run it alone and without killing OSDs.

.. option:: --seed <number>

   Makes the same choices again. The order in which replies arrive still differs.

.. option:: --max-failures <number>

   Go on until so many objects have failed. The default is 1.

.. option:: --stuck-limit <seconds>

   Fail when a request has had no reply for so long, and say which. The default
   is 600, which is meant to be enough while OSDs are killed; 0 turns it off.

.. option:: --require-coverage

   Fail if an activity that these pools allow was never completed, or if a shape
   was sent 100 times or more and never succeeded. Give it a ``--runtime`` of at
   least two minutes. The few shapes that clients send to be refused are listed
   at ``always_refused`` in ``Runner.cc``.

.. option:: --require-shapes <shape>[,<shape>...]

   Fail if one of these shapes never succeeded.

.. option:: --verbose

   Print every op with its reply, and when snapshots were created and deleted.

Activities that the pools do not allow are left out, and the output says so.
It is a failure when one that ``--actors`` names is among them.

The OSDs have to allow all classes::

   osd class load list = *
   osd class default list = *

The test asks one OSD for its limits, such as ``osd_max_object_size``, so it
does not matter whether they are in ``ceph.conf`` or were set with ``ceph
config``. They must be the same for all OSDs, and not change while it runs.

Small limits make the OSDs do in several steps what they do in one for most
objects of this test::

   osd copyfrom max chunk = 65536
   osd recovery max omap entries per chunk = 100
   osd max omap entries per request = 100

Of the clients (``--clients``), the second sends a write again after the first
reply to it (``objecter_retry_writes_after_first_reply``), the third balances
its reads over all replicas or EC shards, and the fourth reads from the nearest.
``rados_replica_read_policy`` is not used: the checker has to know which reads a
replica may answer. The first lines of the output say where each client reads.

Reading a Failure
=================

::

   FAILED: object client_ops.4215.99.rbd-image.1.2.rbd_data.x1.0000000000000001 in pool ec:
   client 2 tid 2016 [15782,15794] truncate-tail [truncate 233472] snapc 6d=[6d,67] = 0 v565
     no write made v565

   the burst, from v560 (size 1048576, snapset 6d={}):
     client 2 tid 2016 [15782,15794] truncate-tail [truncate 233472] snapc 6d=[6d,67] = 0 v565
     client 0 tid 2018 [15795,15815] create-truncate0 [create,truncate 0] snapc 6d=[6d,67] = 0 v575
   before that, since the last audit:
     ...

Each line is one op vector: the client and the tid, which are also in the OSD's
log; when it was sent and answered, on one counter for all ops; the shape; the
ops, where ``[7@4096]`` is a truncate sequence number and size; the snapshot
context; the result, and the user version in the reply. The first op is the one
that does not fit. *The burst* has all that were in flight together with it, or
since the object was last idle.

To see what the OSD did, look for the tid in the log of the primary at ``debug
osd = 20``.

Some other lines:

``The replies are right if the clocks of the hosts differ by up to 1 s``
  After a failure. Only times do not fit, so look at the clocks first.

``no client can use this reply``
  A read returned more than was asked for, or extents that do not fit its data.

``a part of an activity failed``
  An activity could not go on, most likely because it could not decode a reply.
  The line after it has the last reply before that.

``UNDECIDED``
  See above: there were too many orders to try. If an activity has many of them,
  use a smaller ``--max-burst``.

``ops had no space in pool ..., which was not full in the OSD maps that could be had``
  Only a full pool may refuse an op for lack of space. The monitors had already
  deleted some maps, so the test cannot tell whether the pool was full.

``WARNING: slow notify on <object>: ... s with a timeout of ... ms, ...``
  A notify was answered more than 10 seconds after its timeout. While its PG
  was down that is no surprise, so this does not fail the test. The end of the
  line says how many bursts of other requests to the object were answered
  meanwhile: with many of them the PG was active, and it is worth to find out
  what the primary did with the notify.

Adding a Request
================

When a client changes what it sends, change its activity in
``src/test/osd/client_ops/actors_*.cc``. A new shape needs a name and nothing
else: the model works from the ops. It only has to be taught an op or a class
API function that no client used before. ``unittest_client_ops_model`` tests the
model and the checker without a cluster.
