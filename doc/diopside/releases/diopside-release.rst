:orphan:

.. highlight:: rst

.. index::
   pair: Releases; Diopside


Diopside Release Notes
===========================

``Version 5 Diopside``

Introduction
------------

This release is based on XRootD V5/6.

``v5.5.9 Diopside``
===================

2026-12-22

Bug
----

* [EOS-6761] - MGM: Crash at boot in the group drainer when loading the configuration takes close to 60 s


``v5.5.7 Diopside``
===================

2026-11-27

Bug
----

* FUSEX: Add timeouts to accesses to links under /proc/pid to avoid kernel deadlock


``v5.5.8 Diopside``
===================

2026-12-04

Note
-----

* Update eos-xrootd dependency to 6.2.2.


Epic
-----

* [EOS-6713] - MGM/HTTP: Harden token authentication of the WLCG Tape REST API

Bug
-----

* [EOS-6665] - MGM: Overwriting an encrypted or obfuscated file reuses its old keys and the new contents read back as garbage
* [EOS-6668] - MGM: Restoring a file version copies the encryption keys of the current file, so the restored contents can no longer be read
* [EOS-6671] - MGM: An overwrite with eos.versioning=0 deletes the version folder and drops the file's xattrs
* [EOS-6672] - MGM/HTTP: Token scope bypass and missing authentication on the WLCG Tape REST API
* [EOS-6673] - MGM: A versioned overwrite stores the space attributes on the new file version
* [EOS-6674] - MGM: Removing the last hard link leaves its versioned target in the version folder
* [EOS-6676] - MGM: PIO should use gateway model if encryption/obfuscation is required
* [EOS-6680] - MGM: Conversions fail or corrupt files when the default space sets sys.file.obfuscate=1
* [EOS-6681] - NS: ContainerAccounting loses tree size deltas when a directory is removed or moved before they are applied
* [EOS-6686] - MGM: Two renames that swap two files lose both files
* [EOS-6688] - MGM: rm in a sticky-bit directory skips the recycle bin and the quota
* [EOS-6689] - MGM: Symlinks are not counted in quota; "file register -u" errors
* [EOS-6690] - MGM: "fs dropdeletion" leaves leftovers and wipes the whole list
* [EOS-6691] - MGM: Races between recycle purge and restore
* [EOS-6694] - MGM: A move loses the entry when the target name appears meanwhile
* [EOS-6695] - MGM: Directory move updates the tree quota before the move
* [EOS-6696] - MGM: Writers that use only MD locks are not excluded from FUSE
* [EOS-6697] - MGM: FUSE directory moves can create a cycle or detach a tree
* [EOS-6698] - MGM: "eos register" and "eos file versions" can abort the MGM
* [EOS-6700] - MGM: "mkdir -p" reports success when the last step fails
* [EOS-6701] - MGM: rm acts on a file that a rename changed during the delete workflow
* [EOS-6704] - MGM: A file removed while open creates it comes back as an orphan record
* [EOS-6705] - MGM: A conversion merge attaches new replicas to a file removed while the job runs
* [EOS-6706] - MGM/CONSOLE: Recursive operations mishandle names that contain " -> "
* [EOS-6707] - MGM/CONSOLE: "ns benchmark" takes "prefix=..." as a relative path
* [EOS-6708] - Lost fusex writes after broken xroot connection
* [EOS-6716] - MGM/COMMON: Treat an empty token user name as absent
* [EOS-6717] - COMMON: Reset the token user name before every token check
* [EOS-6718] - MGM: Refuse tape REST paths with . or .. components
* [EOS-6720] - MGM: Answer 401 to tape REST requests without credentials
* [EOS-6721] - MGM: Refuse a tape REST change whose token authorizes none of the files
* [EOS-6722] - MGM: Refuse a tape REST query whose token authorizes none of the files
* [EOS-6729] - COMMON: Do not let the VOMS mapping replace the identity of an HTTPS token request
* [EOS-6730] - COMMON: Map an HTTPS request with a WLCG token or macaroon only by the token
* [EOS-6732] - MGM: A concurrent eos file touch of one new file fails for one client now and then
* [EOS-6734] - MGM: rm fails with EIO while a recycle purge removes the empty date directories, and eos rm can report it as success
* [EOS-6742] - MGM/CONSOLE: "eos --json recycle ls" prints the text table when the recycle bin has entries
* [EOS-6743] - MGM/CONSOLE: "eos --json geosched show snapshot" gives only null entries
* [EOS-6744] - CONSOLE: "eos --json version" lacks the fields of "eos version -m"
* [EOS-6751] - Quota enforcement can be bypassed for move and rename operations

Task
-----

* [EOS-6645] - Extended attributes on a file are not preserved on file overwrite
* [EOS-6693] - MGM: Add the namespace contention test
* [EOS-6710] - COMMON: Logger buffer pool becomes a bottleneck when many threads log at the same time
* [EOS-6714] - TEST: Add a tape REST token instance test
* [EOS-6715] - CI: Run the tape REST token tests in k8s_tape_rest
* [EOS-6719] - TEST: Give the tape REST handler tests an authenticated identity
* [EOS-6731] - TEST: Migrate eos-contention-test to BATS

Improvement
------------

* [EOS-6675] - EOS WFE: Tape recall event dispatch rate degrades as workflow queue grows
* [EOS-6678] - Remove as much as possible the global locking from the MGM code
* [EOS-6679] - Drain RAIN file by moving stripes around
* [EOS-6683] - Move eos to C++20 standard
* [EOS-6684] - File adjustreplica should work as fsck repair
* [EOS-6735] - FST: Shutdown does not terminate the process when the FST runs as PID 1 (containers)
* [EOS-6653] - MGM: unbounded retention of failed drain jobs DrainFs::mJobsFailed grows MGM memory and could be problematic when drain destination selection always fails


``v5.5.7 Diopside``
===================

2026-11-27

Bug
----

* FUSEX: Add timeouts to accesses to links under /proc/pid to avoid kernel deadlock


``v5.5.6 Diopside``
===================

2026-11-23

Bug
----

* [EOS-6666] - CONSOLE: Restore protobuf dispatch for evict and register
* [EOS-6728] - MGM/FST: Do not log the JWT sent to the CTA frontend
* [EOS-6727] - MGM/FST: Retry a WFE gRPC call at once on a new channel

Improvement
------------

* MGM/FST: Retry a WFE gRPC call at once on a new channel


``v5.5.5 Diopside``
===================

2026-11-02

Bug
----

* CONSOLE/CLIENT: Fall back to legacy ``file`` requests for MGMs older than 5.5.1,
  so that ``eos file`` and its aliases work  again against 5.4 servers
* CONSOLE/CLIENT: Send the absolute expiry time for ``eos file share``, previously
  new share links were created already expired


``v5.5.4 Diopside``
===================

2026-10-13

Bug
----

* MGM: Fix regression in MGM HA status display for slaves and add tests for HA transition
* [EOS-6662] - MGM: Recycler removes empty project bins (rid:X), so they come back without their egroup ACLs

New Feature
------------

* [EOS-6664] - Add support for PIO write mode for RAIN files


``v5.5.3 Diopside``
===================

2026-10-08

Note
-----

* Update eos-xrootd dependency to 6.2.0.

Bug
----

* [EOS-6641] - Too many _access log entries when polling CTA files
* [EOS-6644] - MGM - HTTP TPC - COPY with src = destination erases destination
* [EOS-6646] - `eos scitoken create-keys` intermittently generates invalid P-256 JWK coordinates
* [EOS-6652] - FileInsert still fetches from individual `checksum` field rather than `checksums`
* [EOS-6661] - Rejected dumps leak semaphore slots

New Feature
------------

* [EOS-6657] - MGM: Drain - Add space.drain config to allow deletion of files in recycle-bin

Improvement
-------------

* [EOS-6183] - doc: document inodes & inode quota
* [EOS-6496] - Add in the web or either eos docs the meaning of FST (File STorage service)


``v5.5.2 Diopside``
===================

2026-09-24

Bug
----

* [EOS-6639] - MGM: eos chown -r may fail with invalid argument error despite being successful
* [EOS-6647] - FST crash when DNS resolution fails
* [EOS-6649] - MGM: eos member can query the authenticated user instead of the UID selected with -r
* [EOS-6654] - Add network-online.target and nss-lookup.target dependencies to EOS systemd units to prevent startup failures on slow networks

New Feature
-------------

* [EOS-5957] - Support setting an instance encryption token by space
* [EOS-6640] - Support jsonline output in eos-ns-inspect
* [EOS-6638] - FSCK GRPC streaming


``v5.5.1 Diopside``
===================

2026-08-26

Note
-----

* Update eos-xrootd dependency to 6.1.1.

Bug
----

* [EOS-6577] - Race condition ns recompute_tree_size and tree move operation
* [EOS-6609] - FUSE: Versioning issue when directories/files contain '&' in the name
* [EOS-6611] - Add tests for the format of the eos archive file
* [EOS-6612] - NODE RM fails to clean up config entry when node is no longer in FsView
* [EOS-6613] - MGM deadlocks when SIGSEGV
* [EOS-6614] - Macaroon passed by authz opaque needs double encoding from the user
* [EOS-6615] - FUSEX: stale metadata served after silent loss of MGM→client ZMQ broadcasts
* [EOS-6618] - FST crash CheckSum::SetXSMap
* [EOS-6620] - FST crash in XrdFstOfsFile::read via unsigned read return value
* [EOS-6621] - Drop command triggers the loading of the file list for FileSystems
* [EOS-6622] - Avoid adding user "nobody" as sudoer
* [EOS-6627] - Wrong sched.capacity for sharedfs FSTs
* [EOS-6631] - MGM: Ls - Fix -h and -d flags
* [EOS-6632] - MGM: quota rmnode and fs dropfiles does not ask for confirmation code
* [EOS-6633] - Conversion of obfuscated files always fails with a checksum validation error
* [EOS-6634] - MGM: HTTP - Scitokens with wrong scope redirects to FST on XRootD port

New Feature
------------

* [EOS-6429] - WLCG HTTP-TPC data integrity check
* [EOS-6405] - Implement WLCG HTTP-TPC data integrity
* [EOS-6430] - MGM: Add support for Repr-Digest HTTP PUT
* [EOS-6610] - Expose gRPC API to create version folder
* [EOS-6453] - MGM: Add support for Want-Repr-Digest HTTP GET
* [EOS-6636] - MGM: Remove confirmation for quota rmnode and fs dropfiles


Improvement
------------

* [EOS-6453] - MGM: Add support for Want-Repr-Digest HTTP GET
* [EOS-6636] - MGM: Remove confirmation for quota rmnode and fs dropfiles
* [EOS-4395] - Move the eos file command to Protobuf
* [EOS-5525] - RFE: uniform interface to EOS MGM "space" parameters ("status" vs "config")
* [EOS-6222] - Add space name in eos report
* [EOS-6378] - RFE: support for quota node rename / move ("Unable to rename - source is a quota node")
* [EOS-6447] - MGM,FST: Add the possibility to set the checksum type in addition to the checksum value of a file to be transferred
* [EOS-6608] - Improve Fusex and IOStat space variables
* [EOS-6616] - MGM: Add JSON output to eos find --fileinfo


``v5.5.0 Diopside``
===================

2026-06-24

Note: Update dependency to xrootd/eos-xrootd 6.0.3 release.

Bug
----

* [EOS-4181] - CLI not working with escaped paths
* [EOS-5708] - Parallel writes to EC files is not prevented
* [EOS-5905] - CLI as root impossible via sss on IPV6 only MGM
* [EOS-6302] - Scheduler should take into account EC
* [EOS-6462] - space quota not updated on concurrent file deletion (commit after delete?)
* [EOS-6556] - EOSATLAS high heartbeats for nodes, file systems fine
* [EOS-6559] - fsck should fix files with all zero checksum and non-zero size
* [EOS-6567] - EOS fails to compile with GRPC 1.67.0 and later
* [EOS-6593] - Creating a symlink doesn't update eos.ttime of parent dir
* [EOS-6595] - EOS MGM blocked after QDB master change.
* [EOS-6600] - silence FST startup log error when FS device not accessible
* [EOS-6604] - FUSE creates zero-byte namespace entries under immutable ACL directories
* [EOS-6607] - Fuse crash in lxplus during open
* FUSEX: Extend client-side unix uid transport to 33 bits to allow uids > 1M.

Improvement
------------

* [EOS-4802] - Expose the EOS version through the grpc and/or XrdHTTP interfaces
* [EOS-5755] - Honour eos.excludefsid also for read access
* [EOS-6023] - RFE: MGM: treat /var/eos/ns-queue/ as expendable ?
* [EOS-6389] - RFE: groupdrainer to randomize file candidates
* [EOS-6605] - Trigger CTA regression tests using Downstream pipelines


 ``v5.4.12 Diopside``
===================

2026-08-26

Note
----

* Update eos-xrootd dependency to 5.9.7

Bug
----

* [EOS-6609] - FUSE: Versioning issue when directories/files contain '&' in the name
* [EOS-6614] - Macaroon passed by authz opaque needs double encoding from the user
* [EOS-6627] - Wrong sched.capacity for sharedfs FSTs
* [EOS-6634] - MGM: HTTP - Scitokens with wrong scope redirects to FST on XRootD port

Improvement
------------

* [EOS-6616] - MGM: Add JSON output to eos find --fileinfo


``v5.4.11 Diopside``
====================

2026-08-05

Bug
----

* [EOS-6620] - FST crash in XrdFstOfsFile::read via unsigned read return value
* [EOS-6621] - Drop command triggers the loading of the file list for FileSystems
* [EOS-6622] - Avoid adding user "nobody" as sudoer
* FST: Fix io bandwidth limitation enforcement computation
* MGM: Fix tape REST API implementation to follow WLCG specification


``v5.4.10 Diopside``
====================

2026-07-30

Bug
----

MGM: Fix eosView/FsView lock inversion in Drop


``v5.4.9 Diopside``
===================

2026-07-27

Bug
----

* [EOS-6615] - FUSEX: Resync the client after a ZMQ reconnection


``v5.4.8 Diopside``
===================

2026-07-09

Bug
---

* FUSEX/COMMON: Extend FUSE uid transport and use '.' for large uids
* MGM: allow 'oauth2' as protocol running proc commands

``v5.4.7 Diopside``
===================

2026-06-11

Bug
---

* COMMON: Fix bug in multi-origin tokens, which might have rejected a later listed origin
* MGM: Disable NS caching for slave MGMs when default cache limits are overwritten in the configuration
* [EOS-6556] - EOSATLAS high heartbeats for nodes, file systems fine

New Feature
-------------

* [EOS-6603] - Support project recycle bin in eos recycle ls using the --project <path> option.


``v5.4.6 Diopside``
===================

2026-06-09

Bug
----

* [EOS-6601] - EOS MGM restart creating shadow container entries
* [EOS-6602] - MGM crash in fsck best effort


``v5.4.5 Diopside``
===================

2026-06-02

Bug
----

* [EOS-6591] - Investigate atlas aibuild build machines blocked on eos fuse
* [EOS-6593] - Creating a symlink doesn't update eos.ttime of parent dir
* [EOS-6598] - EOS MGM crash due to uncaught exception


``v5.4.4 Diopside``
===================

2026-05-21

Bug
----

* MGM: Honor sys.owner.auth in the FuseServer cap path and align semantics
* MGM: Disable NS cache as early as possible to avoid shadow entries created by the the quota nodes on a slave MGM


``v5.4.3 Diopside``
===================

2026-05-12

Bug
----

* [EOS-5500] - eos CLI - should give error on unknown options
* [EOS-6451] - MGM: Quota recomputation does not update user files/bytes if no files own by user
* [EOS-6579] - Spurious crashes in the file deletion tests
* [EOS-6592] - MGM deadlock during balancing and FsView reload

New Feature
------------

* [EOS-6589] - RFE: do not prevent "open" files from being downloaded by web clients

Improvement
-------------

* [EOS-6254] - RFE: do no log (full) GRPC tokens
* [EOS-6400] - RFE: fake-delete Office files from SMB


``v5.4.2 Diopside``
===================

2026-04-13

Bug
----

* MGM: Remove FsView write lock that does nothing

``v5.4.1 Diopside``
===================

2026-03-18

Bug
----

* [EOS-6570] - Fuse file move does not update tree size and no. of files
* [EOS-6571] - FST crashes due to SIGFPE
* [EOS-6576] - FST individual stripe checksum not properly bandwidth limited

Improvement
------------

* [EOS-3963] - Retire Schedule2Delete in favor of the FST manually checking its own unlinked file list

User Documentation
--------------------

* [EOS-6574] - Document FUSE Client recovery avoiding Reboot for FNAL


``v5.4.0 Diopside``
===================

2026-02-27

Major Change
------------

* **Recycle Bin Configuration Update**: The recycle bin configuration has been refactored.
  Please see :doc:`5.4.0/recycle_bin_config` for important migration instructions regarding new configuration commands and cleanup of legacy attributes.
* **MQ removal**: The MQ support has been dropped.
  Upgrading from an EOS version with MQ support to EOS 5.4.0 is disruptive as it requires a full instance restart.
* **Upgrade procedure**: When upgrading from a 5.3.* version the FSTs need to be upgraded first. This constraint is introduced by a change of the encryption/encoding of the opaque infromation. Only after all the FSTs are running 5.4 can the MGM be upgraded.

Bug
---
* [EOS-5973] - old(+broken) recycle bin file is not being automatically purged
* [EOS-6203] - MGM: Touch - return "Is a directory" instead of "file exists"
* [EOS-6476] - MGM deadlocked due to slow FST config propagation
* [EOS-6484] - eos and eoscp command line tools do not support roots:// protocol
* [EOS-6505] - Investigate orphans in EOSATLAS
* [EOS-6519] - MGM "Stall" messages tend to break log format
* [EOS-6530] - EOS fails to detect broken disk with failed S.M.A.R.T. test
* [EOS-6535] - directory listing cache unsafe in Multi threaded scenarios
* [EOS-6537] - Cannot boot EOS filesystem with "eos fs boot"
* [EOS-6541] - Steady increase in orphan files in EOS CMS after upgrade to EOS 5.3.25
* [EOS-6543] - FUSE booking size requires n times more space than it should
* [EOS-6552] - Invalid URI encoding in Location header violates RFC 3986 and RFC 9110
* [EOS-6553] - Group drainer looping when file systems hold ghost entries
* [EOS-6554] - LRU scan sometimes being spammed
* [EOS-6555] - filesystem reboot is required when enabling scheduling group

New Feature
-----------

* [EOS-6384] - MGM: Redirect clients upon Macaroons request if MGM is a redirector
* [EOS-6516] - RFE: shared recycle bin

Task
----

* [EOS-6491] - MGM: error: unable to push conversion job to QuarkDB (errc=0) (Success)
* [EOS-6507] - FST: HTTPHandler's use of XrdSecEntity fields
* [EOS-6526] - [MGM] FlatScheduler does not take quota into account
* [EOS-6547] - Allow Remote-User header to contain uid

Improvement
-----------

* [EOS-5430] - Improve printed information for hard-links
* [EOS-5672] - Hardlinks have a inconsistent number of stripes!
* [EOS-5939] - IOBW & IOPING
* [EOS-6275] - RFE: replace "eos fsck config toggle-repair" with explicit "on" and "off"
* [EOS-6299] - Add support for multiple checksums
* [EOS-6367] - Improve Recycler to avoid doing a full find
* [EOS-6442] - RFE: better support for symlinks in "eos fileinfo": do not follow, print type.
* [EOS-6509] - Add in the EOS Archive docs which fails are not entitled for archiving
* [EOS-6510] - RFE: hard/soft links to not be reported as "plain" layout in "space inspector"
* [EOS-6517] - RFE: GRPC to use common logging format (or log less)
* [EOS-6545] - fs add with -r option
* [EOS-6546] - Remove MQ
* [EOS-6548] - Disallow modifying the obfuscate and encrypted xattrs from fusex
* [EOS-6551] - Dump average/threshold stats used by groupdrainer

User Documentation
------------------

* [EOS-6345] - Add section about XRootD pmark configuration


``v5.3.31 Diopside``
====================

2026-02-27

Feature
-------

* [EOS-6563] MGM: LRU - Add LRU option to clean files based on their size and age
* MGM: Quota: Do not multiply bookingsize by number of filesystems

``v5.3.30 Diopside``
====================

2026-02-17

Bug
---

* [EOS-6566] MGM: Avoid dropping replicas sitting on unmounted/unavailable disk during fsck repair procedure.


``v5.3.29 Diopside``
====================

2026-02-09

* Update dependency to xrootd/eos-xrootd 5.9.1 release.


``v5.3.28 Diopside``
====================

2026-02-05

Bug
----

* MGM: Fix handling of secondary groups that might be missing when an internal cache clean-up is done.
* FUSE: Serialise fetching metadata of same inode. Fixes a race condition between listing/no-listing requests seen by JRC.


``v5.3.27 Diopside``
====================

2025-11-26

Bug
----

MGM: Delete the configuration engine object during the MGM shutdown
to avoid any possibility that this is reused during the destruction
of the FsView that might in turn lead to deletion of file systems
from the configuration.


``v5.3.26 Diopside``
====================

2025-11-13

Bug
----

* [EOS-6514] - Make more robust file inspector stats load
* [EOS-6534] - Rename via gRPC does not respect ACLs
* [EOS-6536] - eosxd crash on el10 node
* [EOS-6540] - SIGSEGV in recompute_tree_size


``v5.3.25 Diopside``
====================

2025-10-30

Bug
----

* [EOS-6525] - EOS token scope not set for directory listings
* [EOS-6527] - FST: HTTP - Range-Request with outer value > file size should not send back an error
* [EOS-6528] - CLI: Acl - Cannot set 't' ACL via eos acl command
* [EOS-6529] - space-level "sys.acl" gets persistently duplicated after further ACL changes

New Feature
------------

* [EOS-6276] - Track and enforce EOS quotas by logical bytes instead of raw physical bytes
* [EOS-6520] - Create a command that does move and symlink at once

Improvement
------------

* [EOS-6426] - NS: Replace with the new NS locking recompute_tree_size


``v5.3.24 Diopside``
====================

2025-10-08

Bug
----

* [EOS-6500] - Malformed OAUTH token can crash MGM

``v5.3.23 Diopside``
====================

2025-10-02

Bug
----

* [EOS-6500] - Malformed OAUTH token can crash MGM
* [EOS-6501] - [MGM] EosToken - Do not validate path for tape REST API access
* [EOS-6503] - GRPC find request with token ACL gets error - path outside token scope

Improvement
------------

* [EOS-6508] - Support multi-path EOS tokens with shared ACL


``v5.3.22 Diopside``
====================

2025-09-19

Bug
----

* [EOS-6487] - [HTTP] HTML-escape body of error messages before replying to the client
* [EOS-6489] - TPC for direct I/O enabled FSTs fails
* [EOS-6495] - Support EOS tokens to run find command
* [EOS-6497] - Support EOSAUTHZ env for 'eos cp' commands
* [EOS-6498] - Disable synchronously stripe checksum computation

Improvement
------------

* [EOS-6483] - Allow Space attributes to define WFE trigger
* [EOS-6488] - Rate limit scan of stripes


``v5.3.21 Diopside``
====================

2025-09-02

Bug
----

* [EOS-6449] - Stripe checksum rescanned after upload
* [EOS-6482] - [MGM] HTTP - Cannot set eos.app in case grpc/https authentication is used
* FST: Properly register recovered stripes for RAIN files when recovery does
  not happen at the entry server. Fixes recovery of under-replicated RAIN files.


``v5.3.20 Diopside``
====================

2025-08-28

Bug
----

* [EOS-6480] - FuseServer needs to use Space ACLs in FillContainerCAP & ValidatePERM
* [EOS-6481] - Listing file names longer than 4k crashes the MGM


``v5.3.19 Diopside``
====================

2025-08-22

Bug
----

* FST: Make sure that during RAIN file recovery also the newly created stripes
  are properly registered in the namespace.


``v5.3.18 Diopside``
====================

2025-08-21

Note
-----

* Update dependency eos-xrootd/xrootd to version 5.8.4.

Bug
----

* [EOS-6473] - FST "failed to parse metadata info" for corrupted namespace entries
* [EOS-6474] - FST "failed to parse metadata info" for "checksum=none"
* [EOS-6478] - Filesystem setup fails to create .eosfsid file


``v5.3.17 Diopside``
====================

2025-08-07

Bug
----

* [EOS-6467] -  EOS file encryption : easy to lose content when using file encryption
* [EOS-6468] - "eos fsck report --error ..." mis-counts entries
* [EOS-6471] - FST validity expires after stalls of more than 60 seconds


New Feature
------------

* [EOS-6458] - RFE: "EOS token" file per FUSEX mountpoint

Improvement
------------

* [EOS-6466] - RFE: "best effort" repair to recreate replicas for empty files (missing all replicas)


``v5.3.16 Diopside``
====================

2025-08-01

Bug
----

* [EOS-6283] - non-default "max_drain_threads" not persisted over MGM restarts
* [EOS-6433] - FUSEX "touch" causes "Status: fuse::missingcommmits"
* [EOS-6440] - left-behind namespace entry with "Container #0 not found", for deleted file
* [EOS-6445] - Repair failed due to unscanned replica
* [EOS-6456] - Converter uses filename internally, fails on '?' '&'
* [EOS-6457] - drainfailure: wrong (=empty) MGM+FST1 checksum prevents drain
* [EOS-6460] - Race condition in EOS set ACL
* FST: Disable individual stripe checksums for RAIN files until existing
  performance limitations are addressed.

Improvement
------------

* [EOS-6100] - "file adjustreplica" says "No such file or directory", should say "file already tracked"
* [EOS-6257] - RFE: "quota ls" without need for 'adm' membership or 'q' ACL
* [EOS-6313] - RFE: auto-retry draining for files with "Operation expired"
* [EOS-6396] - One replica to be fixed by fsck best effort
* [EOS-6446] - fsck best effort fix one replica existing when mgm believes is xs 0
* [EOS-6455] - MGM: WFE - prepare - don't update the requestID if it does not change
* [EOS-6454] - MGM,FST: Add jwt to grpc WFE calls

New Feature
------------

* MGM: Add support for space level extended attributes


``v5.3.15 Diopside``
====================

2025-06-23

Improvements
------------

* [EOS-6434] - MGM: PROPFIND - Display D flag if ACL forbids deletion but user is owner
* [EOS-4720] - FST: Return EAGAIN instead of EBUSY in case a file is opened for writing via HTTP
* [EOS-6436] - MGM: Acl - Log the ACL modification that took place
* [EOS-6432] - MGM: Remove unnecessary if statement


``v5.3.14 Diopside``
====================

2025-06-10

Bug
----

* FST: Fix memory leak when scanning RAIN files
* FST: Fix possible crash (ABRT) when wrong type of object is being printed
* FST: Fix crash when scanning RAIN files with less than the expected number of stripes
* [EOS-6423] - Avoid creating orphan leftovers on open with create flag fails


``v5.3.13 Diopside``
====================

2025-05-26

Bug
----

* FST: Fix undefined behaviour due to order of evaluation of the method
  parameters which was leading to files not having the checksum value set.


``v5.3.12 Diopside``
====================

2025-05-21

Note
-----

* Update eos-xrootd dependency to version 5.8.2 which matches xrootd-5.8.2
  plus an important fix for missing responses in the XRootD client.


Bug
----

* [EOS-6316] - Crash when handling Report regex
* [EOS-6406] - Fix eoscta report log formatting
* [EOS-6408] - Potential mutex deadlock while issuing eos df command
* [EOS-6409] - rapid "rep_missing_n" increase

Improvement
-----------

* [EOS-6300] - Improve RAIN scanning load by using full stripe checksums or other mechanisms
* [EOS-6407] - Add possibility to recover QDB backup in raft-mode
* [EOS-6414] - Use adler32 for stripe checksum
* Improved namespace locking for bulk file deletion with recycle-bin policies


``v5.3.11 Diopside``
====================

2025-05-07

Bug
----

* [EOS-6042] - QDB stuck in publishing
* [EOS-6358] - MGM: Null group in FsView::mGroupView (segfault in heartbeat check)
* [EOS-6360] - Removal of xattr not possible via gRPC
* [EOS-6361] - Propagate update to FSTs when symkey is update on the MGM
* [EOS-6379] - RAID5 requires 6 stripes
* [EOS-6383] - eoscp PIO open mode does not work with larger block sizes
* [EOS-6398] - [MGM] A user should be able to "rename" a file they own regardless of !d ACL

New Feature
------------

* [EOS-6386] - Add thread names where relevant
* [EOS-6392] - Force overriding an existing symlink

Improvement
------------

* [EOS-6359] - On the HTTP interface do not return HTML/CSS formatted
* [EOS-6363] - Clean up old removed nodes from the global config map
* [EOS-6399] - MGM: Use ADM_UID and ADM_GID


``v5.3.10 Diopside``
====================

2025-04-07

Note
-----

* Update eos-xrootd/xrootd dependency to version 5.8.0


Bug
----

* [EOS-6356] - Mapping: constant hit of LDAP for secondary accounts
* [EOS-6364] - [MGM] EOS ACL recursive settings breaks ACLs already set



New Feature
------------

* [EOS-6368] - Implement eos-ports-block and eos-ports-reset-default
* [EOS-6370] - https gfal-ls with redirector does not work
* [EOS-6371] - Add gRPC support for MGM/FST - CTA Frontend protobuf communication


``v5.3.9 Diopside``
====================

2025-03-06

Bug
----

* [EOS-6330] - HEAD requests are not executed on FSTs
* [EOS-6348] - GRPC: set attribute does not honor the recursive flag

New Feature
------------

* [EOS-6349] - Support qclient persistency layer type in config/ns output

Improvement
-----------

* [EOS-6331] - Print start and stop of file sync operations in the FST log
* [EOS-6353] - RFE: GRPC with TLS but _not_ certificate auth

``v5.3.8 Diopside``
====================

2025-03-04

Bug
----

* [EOS-6217] - eosxd looping in async open during write recovery
* [EOS-6326] - fusex: crash in eosxd (fusex) around Proxy::Factory
* [EOS-6347] - Conversion policies should better handle N/A file systems
* MGM: Improvements to the geotree update process when running without MQ.
* MGM/FST: Fix fs registration bug when running with MQ due to the deletion
  of the shared hash object.


``v5.3.7 Diopside``
====================

2025-02-26

Bug
-----

* [EOS-6339] - Do not abort if a configuration entry is wrong

New Feature
-------------

* Add a very basic eos-diagnostic-tool

``v5.3.6 Diopside``
====================

2025-02-24

Bug
-----

* [EOS-6338] - Gateway REST API hangs on p2

``v5.3.4 Diopside``
====================

2025-02-17

Bug
-----

* [EOS-6327] - MGM: MGM crash in eos::common::FileSystem::getCoreParams(this=0x0)

``v5.3.5 Diopside``
====================

2025-02-21

Bug
----

* [EOS-6332] - MGM crash in ReplicationTracker
* [EOS-6333] - GeoScheduler views are not always updated with no-MQ
* [EOS-6334] - MGM slave tries to save Iostat configuration
* [EOS-6336] - Possible FST deadlock on the mFsMutex
* [EOS-6337] - Memory leak when handling HTTP chunk uploads


``v5.3.4 Diopside``
====================

2025-02-17

Bug
----

* [EOS-6327] - MGM crash in eos::common::FileSystem::getCoreParams(this=0x0)


``v5.3.3 Diopside``
====================

2025-02-14

Bug
-----

* [EOS-6243] - MGM stuck on EOSHOME-I04 (no reply to "ns stat")
* [EOS-6247] - non-removable "eos access" rule
* [EOS-6277] - FS error status not reset at successful boot
* [EOS-6317] - Starting conditional EOS services: Too few arguments.
* [EOS-6318] - _access lines >52% of xrdlog.mgm
* [EOS-6322] - Regression in CTA archiving
* [EOS-6324] - eos find on / fails
* [EOS-6325] - MGM crash around DrainFs::UpdateFinishedJob
* [EOS-5992] - RFE: faster MGM graceful restart ("systemctl restart eos@mgm")

New Feature
-------------

* [EOS-6310] - MGM: HTTP - Allow users to overwrite eos.app tag via HTTP path opaque query


``v5.3.2 Diopside``
====================

2025-02-10

Bug
----

* MGM: Fix possible deadlock during draining and fix drain counters


``v5.3.1 Diopside``
====================

2025-02-06

Note
-----

* Update eos-xrootd/xrootd dependency to version 5.7.3
* Update eos-grpc-gateway dependency to version 0.2.0


Bug
----

* [EOS-6269] - e-group membership does not seem to synchronize
* [EOS-6279] - GRPC: honor the "app" attribute on upload and setAttr
* [EOS-6282] - "eos whoami" abort()s
* [EOS-6294] - eos: ipc socket protection from user crafted input
* [EOS-6306] - FST keeps deleted SharedHash obj in memory
* [EOS-6311] - file read handle caching used for full file http GET
* [EOS-6314] - SIGUSR2 overwrites stacktraces

Improvement
------------

* [EOS-6182] - GRPC: extend all requests to improve traceability
* [EOS-6248] - Persist last run of inspector
* [EOS-6271] - RFE: log "banned" identity
* [EOS-6288] - RFE: align GRPC to other clients when dealing with hardlinks and tombstones
* [EOS-6301] - RFE: "eos find --purge atomic" should bypass recycle bin
* [EOS-6303] - Clients.log: review logline "::open   acl= r= w= wo= egroup= shared= mutable= facl="


``v5.3.0 Diopside``
====================

2024-12-03

Bug
----

* [EOS-4297] - mkdir in CLI does not throw EEXIST
* [EOS-5012] - "recycle config –lifetime" only accepts value in seconds
* [EOS-5266] - Wrong password file sends eos-ns-inspect into an endless error loop
* [EOS-5307] - recycle bin purging cannot delete files with '->' in the name
* [EOS-5748] - TPC job timeout can corrupt the RAIN stripes it should recover
* [EOS-5847] - FST bootfailures (due to race condition?)
* [EOS-5909] - high rate of CRIT: "Attempted to add file with name..while a different file exists already there."
* [EOS-5936] - quarkdb-validate-checkpoint aborts when opening "too many" .sst files
* [EOS-5940] - MGM lockup for several minutes (but recovered)
* [EOS-5950] - Undrainable "cannot retrieve file meta data"-files
* [EOS-6014] - WIP: Inconsistencies between old and new find
* [EOS-6031] - several eosViewRWMutex "locked" episodes after MGM restart
* [EOS-6042] - QDB stuck in publishing
* [EOS-6118] - "eos fs mv" between FSTs should keep existing "group"
* [EOS-6126] - Recovery OpenAsync cannot open file anymore in eosxd
* [EOS-6128] - Files written with UTF8 characters when not allowed
* [EOS-6144] - Filenames with a special word break the EOS CLI
* [EOS-6146] - undrainable ".sys.a" files (wrong checksum), possibly after "atomic" upload from CERNBox
* [EOS-6152] - Find for path that contains symlink fails
* [EOS-6153] - fs boot command remove the default disk sync flag
* [EOS-6155] - Touch should NOT require 10737418240 bytes as booking size
* [EOS-6158] - Drain race condition leaving files in the tracker
* [EOS-6173] - Corrupted file entries after namespace failover
* [EOS-6178] - Misleading error message "Invalid argument" for command eos cp
* [EOS-6179] - Cannot remove gid membership via eos vid rm membership
* [EOS-6181] - eos -j JSON format changed
* [EOS-6187] - Some 0-length files are not reported as being on disk
* [EOS-6189] - [Acl] Recursive setting of ACL stops if at least one _attr_set() failure happens on a directory
* [EOS-6191] - Silent fail when removing file with weird characters
* [EOS-6192] - eos ls can not display files containing ampersand characters
* [EOS-6195] - [FST] Write recovery - Avoid deleting a file that successfully got written during the write recovery transfer
* [EOS-6198] - MGM - Globbing does not properly work
* [EOS-6202] - eos file tag not working with fid:/fxid:
* [EOS-6204] - SIGUSR1 stacktraces (/var/eos/md/stacktrace.TIME) should not be world-writeable
* [EOS-6205] - FUSEX: timing-related access issue (initial "No such file or directory" (Kerberos, ACRON)
* [EOS-6211] - fst segfault or hang, async close triggered during XrdFstOfsFile destructor
* [EOS-6217] - eosxd looping in async open during write recovery
* [EOS-6220] - Balancing should take into consideration the FileSystem configstatus
* [EOS-6233] - MGM stuck on EOSHOME-I00 for 8min
* [EOS-6234] - Persist redirect access configuration
* [EOS-6235] - [MGM] Potential deadlock on rename during quota nodes fetch

New Feature
------------

* [EOS-5648] - FSCK: Contemplates files (and containers!?) that are detached from the namespace tree
* [EOS-6165] - Limit number of staging requests allowed on EOSCTA
* [EOS-6201] - [MGM] Tape REST API - Implement "default" targeted metadata handling
* [EOS-6256] - MGM/FST: Adding retry mechanism for failed CTA Frontend DNS resolution

Task
-----

* [EOS-6132] - HTTP - Return 424 "Failed dependency" for files stored on tape with no disk copy
* [EOS-6170] - Push EL9 docker images to registry
* [EOS-6180] - [eoscp] Preserve file' creation timestamp with --preserve option
* [EOS-6200] - MGM - HTTP Take into account OpenWriteCreate limit
* [EOS-6228] - [FST] HTTP - Add pmark.appname to adapt with the new scitags specifications

Improvement
------------

* [EOS-3064] - QuarkDB: use common logging format, incl human-readable timestamps
* [EOS-3319] - Drop usage of rand() throughout eos
* [EOS-3538] - Add detection of files in "deletion limbo" to eos-ns-inspect
* [EOS-3601] - Remove stdOut, stdErr and retc variables from IProcCommand interface
* [EOS-4584] - RFE: "eos acl --list" to return both 'user' and 'sys' ACLs by default, allow specifying both
* [EOS-4640] - eos-ns-inspect force exit when crosstalk errors happen
* [EOS-5078] - eos member command argument check
* [EOS-5310] - Shard conversion files in the top level `/eos/.../proc/conversion/` directory
* [EOS-5311] - Reduce ConverterDriver dependency on QDB and improve performance
* [EOS-5639] - Add file metadata to file deletion requests in eosreport
* [EOS-5726] - "vid gateway add/remove" and "vid ls" output format(s)
* [EOS-5828] - Propagte number of files/dirs (treeCount)
* [EOS-5846] - "rename" (between directories) should honour "!d policy" (others?)
* [EOS-5994] - faster shutdown of "recycler server"
* [EOS-5997] - faster shutdown after "finalizing namespace views": gOFS->namespaceGroup.reset()
* [EOS-6000] - Add 'paranoid' repair option to FSCK
* [EOS-6093] - Add ns command to display the list of tracked files
* [EOS-6123] - RFE: do not "recycle", "drain", "balance" atomic files - just delete, avoid creating them
* [EOS-6127] - FSCK repair besteffort for MGM checksum 0 and only one replica
* [EOS-6130] - RFE: metric for NS caches "hit rate"
* [EOS-6137] - FST slow boot: heavy stat() from eos::fst::FmdAttrHandler::ResetDiskInformation ?
* [EOS-6188] - NS Locking opt - Refactor ContainerAccounting's queue for update to avoid deadlocks
* [EOS-6196] - RFE: allow to turn off "globbing"
* [EOS-6206] - eos archive should handle retries for various CTA failures
* [EOS-6215] - RFE: do no require "sudoer" role for internal components+already-privileged accounts
* [EOS-6231] - Remove old Recycle implementation
* [EOS-6236] - Add eos space config rm command
* [EOS-6249] - high-rate logs: FuseServer::Clients::RefreshEntry
* [EOS-6250] - high-rate logs: ::ProcessReq msg="normalize hdr"
* [EOS-6258] - high-rate logs: HttpHandler::HandleRequest() header logging
* [EOS-5985] - Improve eos rmdir error message


``v5.2.28 Diopside``
====================

2024-10-17

Bug
----

* [EOS-6065] - MGM memory increase/leak (EOSHOMEs)
* [EOS-6217] - eosxd looping in async open during write recovery


``v5.2.27 Diopside``
====================

2024-10-01

Note
-----

* This release is targeted for the CTA use-case as it's built with eos-xrootd/xrood 5.7.1
  that contains some HTTP header passing functionality required for CTA.
* Built with eos-xrootd/xrootd 5.7.1


``v5.2.26 Diopside``
====================

2024-10-01

Bug
----

* [EOS-6205] - FUSEX: timing-related access issue (initial "No such file or directory" (Kerberos, ACRON)
* [EOS-6207] - eos fusex crash
* [EOS-6211] - fst segfault or hang, async close triggered during XrdFstOfsFile destructor

New feature
------------

* [EOS-6200] - MGM - HTTP Take into account OpenWriteCreate limit


``v5.2.25 Diopside``
====================

2024-07-05

Note
----

* This EOS release is based on eos-xrootd-5.6.11 which itself bring important fixes like
  - memory leaks in the XRootD python bindings
  - fixes to crashes seen in production with EOS etc.

Bug
----

* [EOS-6087] - [eoscp] Intermittent segmentation faults in LHCb datamovers
* [EOS-6155] - Touch should NOT require 10737418240 bytes as booking size
* [EOS-6172] - man eos-ls wrong formatting
* [EOS-6197] - Report: Undefined behavior in constructor if sec.host is an empty string (deletion)
* [EOS-6126] - Recovery OpenAsync cannot open file anymore in eosxd


``v5.2.24 Diopside``
====================

2024-05-23

Bug
---

* [EOS-6112] - Remove reliance on 'errno' from _dropallstripes() and other functions MGM(CTA)
* [EOS-6148] - Too many levels of symbolic links unexpectedly reported on eosxd mounted fs

New Feature
------------

* [EOS-6150] - Print archive metadata in eoscta report MGM(CTA)
* Add new eos-mgm-monitoring package containing a series of helper scripts for monitoring.

Improvement
------------

* [EOS-6139] - MGM - HTTP GET issues 2 consecutive stats instead of only one


``v5.2.23 Diopside``
====================

2024-04-30

Note
----

* Update eos-xrootd dependency to 5.6.10 - this version includes important
  optimizations for the use of OpenSSL 3.

Bug
----

* [EOS-5972] - rising "HB is stuck" time, apparent deadlock wait_upstream/mdcflush
* [EOS-6109] - Rename - Deadlock with concurrent renames
* [EOS-6120] - deadlock during EosFuse::mkdir

Improvement
------------

* ALL: Many compilation warning fixes


``v5.2.22 Diopside``
====================

2024-04-09

Bug
----

* [EOS-6116] - FUSEX: fix eosxd callback handler when a file is moved on top of an existing file
* [EOS-6115] - FUSEX: fix invisible directories if the name had been put into the ENOENT cache
* [EOS-6111] - FST: mark readV errors as read IO errors in the report log
* [EOS-6110] - MGM: fix loop in devices thread in non-master MGMs
* FST - fix interface speed reading


Improvement
------------

* [EOS-6117] - FST: ErrorReports are suppressed on FSTs when over 4 Hz to 1Hz + marker
* [EOS-6114] - FUSEX: eosxd and MGM share the same assumption, that as an owner of directory you can delete a file of another person even if !d was specified for the group


``v5.2.21 Diopside``
====================

2024-03-25

BUG

* [EOS-6105] - fix credential validation in ALMA9 container under chroot environments

``v5.2.20 Diopside``
====================

2024-03-21

Bug
---

* [EOS-6091] - Update PersistentSharedHash before publishing updates
* [EOS-6101] - fs rm no longer sends a notification to the FST


``v5.2.19 Diopside``
====================

2024-03-12


Note
----

* Update dependency to xrootd/eos-xrootd 5.6.9

Bug
----

* [EOS-6085] - EOSPUBLIC mgm crash during BroadcastDeletionFromExternal in rename
* [EOS-6088] - MGM aborts with "what():  std::bad_alloc" under eos::mgm::FuseServer::Caps::BroadcastDeletionFromExternal


``v5.2.18 Diopside``
====================

2024-03-07

Bug
----

* [EOS-6075] - [eoscp] memory leaks and context errors
* [EOS-6078] - eos archive segv in xrootd prepare
* [EOS-6079] - Credential validation fails in chroot container with non local jail lookup
* [EOS-6080] - "eos find --purge atomic" can lock up namespace
* [EOS-6081] - "eos find --purge atomic" can cause slow restarts (FSCK loads one big hash at startup)
* [EOS-6082] - MGM crash from early "eos ns stat" command (under eos::common::ThreadPool::GetInfo)
* [EOS-6084] - "Scheduler is not yet initialized" from early setDiskStatus() (possible: drain?)


New Feature
------------

* [EOS-6045] - Monitor number or kworker processes with 'eos node ls --sys'


Improvement
------------

* [EOS-5185] - FUSEX can not write to logical quotas <= 5GB (hardcoded limit)
* [EOS-5835] - MGM: remove internal redirect for "/" to port 8443


``v5.2.17 Diopside``
====================

2024-02-29

Note
----

* Update dependency XRootD/eos-xrootd to 5.6.8


Bug
----

* [EOS-6061] - Disk drain failure, replicas are on disk, but adjustreplica fails to replicate
* [EOS-6062] - MGM: "fs mv" randomly "forgets" filesystems
* [EOS-6064] - MGM stuck (namespace locking)
* [EOS-6066] - eos cp -r (recursive copy) uses "find", does not work on redirection (?)
* [EOS-6070] - FST aborts with "what():  basic_string::_S_construct null not valid" under eos::fst::ScanDir::CheckFile()
* [EOS-6074] - Crash in FlatScheduler

Improvement
------------

* [EOS-6048] - RFE: FST should not "check for Fmd xattr conversion" at boot


``v5.2.16 Diopside``
====================

2024-02-16

Bug
----

* [EOS-6051] - MGM: fix crash in FSScheduler caused by edgecases at boot time


``v5.2.15 Diopside``
====================

2024-02-15

Bug
----

* [EOS-6044] - FUSEX: fix 0-pointer access into data object map - fixes EOS-6044
* [EOS-6046] - MGM: flat scheduler know honours configuration changes on filesystems immediately

New Feature
-----------

* MGM - return EBUSY and HTTP::CONFLICT when opening a file locked via the xattr interface (collaborative editing)

``v5.2.14 Diopside``
====================

2024-02-13

Bug
----

* [EOS-6009] - FUSEX: don't overwrite FILE:/!tmp locations as KRB5 default location
* NS: Catch exception in FutureVectorIterator destructor


``v5.2.13 Diopside``
====================

2024-02-12

Bug
----

* [EOS-3898] - EOS permissions system incorrectly requires an explicit '+u' privilege for the root user
* [EOS-4763] - ACL set argument 'foo:foo:+d' does not work
* [EOS-4796] - Not consistent behaviour when setting user.acl with attr set and acl --user
* [EOS-6009] - FUSEX: fix retrieval of default kerberos crednetial location if not under FILE:/tmp/
* [EOS-6013] - FUSEX: fix hash function used to cache connections to distinguish container credentials using identical internval paths
* [EOS-6016] - MGM crash during shutdown in eos::mgm::ConverterDriver::ScheduleJob()
* [EOS-6025] - MGM: accumulating "atomic" version files (from sync client) if out of volume quota
* [EOS-6029] - MGM (subprocess?) crash in qclient::FollyFutureHandler::stage()
* [EOS-6038] - MGM misses broadcast message to deal with renames
* MGM: fix 'find --fileinfo --cache'
* FST: fix publishing of 'xrootd' version in 'node ls --sys'
* CONSOLE: fix broken 'eos report' for reads


New Feature
------------

* [EOS-5614] - FUSEX: bypass deletion through recycle bin, if a file is deleted while still open for writign
* [EOS-5879] - [eoscp] Add the possibility to see the version of the command
* [EOS-5956] - Implement default XRootD Attribute functions for xrootd prefixes
* [EOS-6040] - GRPC: implement reycle bin listing with date/index filter
* FUSEX: code refactoring allowing to reuse functionality of eosxd authentication in eoscfsd
* CFSD: adding POSIX passthrough filesystem implementation packaged in new RPM eos-cfsd

Improvement
------------

* [EOS-2373] - Inconsistent handling of linked attributes in attr_ls and attr_get
* [EOS-5614] - Fuse skip recycle bin for known broken files
* [EOS-5717] - [eos-archive] Review the workflow + files with no checksum on destination make the tool crash

Reverted
--------

* MGM/CONSOLE: reverted removing 'eos old find' implementation


``v5.2.12 Diopside``
=========================

2024-02-11

Bug
---

* FST: Fix overflow when reading file larger than 4GB during rain-check
* FST: Fix reading of the network speed value
* MGM: avoid parallel computation of the currently used physical space and cache for 2 minutes
* REVERT: COMMON: RWMutex: lock the mutex name map before finding items


``v5.2.11 Diopside``
=========================

2024-02-06

Note
----

* Update eos-xrootd/xrootd dependency to 5.6.7

Bug
----

* [EOS-6028] - EOS: ACL command help displays wrong option


``v5.2.10 Diopside``
=========================

2024-02-02

Bug
----

* [EOS-6022] - mkdir -p does not broadcast properly to eosxd clients


``v5.2.9 Diopside``
=========================

2024-02-02

Bug
----

* [EOS-6012] - Fix crash in eos::mgm::ConversionJob::Merge() when logging error message


``v5.2.8 Diopside``
=========================

2024-01-29

Bug
----

* MGM: Add legacy find command implementation for old clients.


``v5.2.7 Diopside``
=========================

2024-01-26

Note
----

* Update eos-xrootd/xrootd dependency to 5.6.6

Bug
---

* [EOS-5770] - "eos node ls --sys" - messed-up formatting (newline after "sockets"?)
* [EOS-5877] - MGM crash while registering new FST
* [EOS-5934] - FST "failed to parse metadata info" for existing filenames prevents EA conversion
* [EOS-5949] - undrainable "fuse::needsflush" file - outdated "mgmsize" does not match on-disk size
* [EOS-5986] - Add support for long filename (> 2kB) for Getfmd requests
* [EOS-5987] - RWMutex: concurrent modification of the Mutex Name map
* [EOS-5988] - MGM: concurrent modification of sync Time Accounting class
* [EOS-5989] - concurrent modification of RWMutex at configure stage
* [EOS-5993] - MGM: do not log SYMKEY on start
* [EOS-5998] - FST crash under eos::fst::RainMetaLayout::Open()
* [EOS-5999] - Connection Idle timeouts create broken FUSE replicas
* [EOS-6006] - EOS MGM lockup/unresponsive on EOSPROJECT-I00

New Feature
-----------

* [EOS-5970] - Implement scitags in EOS for HTTP transfers
* [EOS-5971] - Add RX/TX errors and dropped pack errors to FST monitoring
* [EOS-6010] - CLI: Remove eos oldfind from the console

Task
----

* [EOS-6003] - eos: sched ls output doesn't list all disks
* [EOS-6004] - eos: scheduler: active status not taken into consideration

Improvement
-----------

* [EOS-5744] - Forbid archival of directories that contain symlinks
* [EOS-5745] - Forbid archival of directories with 0 size files
* [EOS-5982] - Skip checksumming files with FUSE
* [EOS-5990] - Add FSCK reset


``v5.2.6 Diopside``
==========================

2024-01-15

Bug
---

* [EOS-5977] - NS: Double check md object is not null before constructing md locked object



``v5.2.5 Diopside``
==========================

2024-01-09

Bug
---

SPEC: Fix missing target when building in client mode only


``v5.2.4 Diopside``
==========================

2023-12-18

Note
----

* Update eos-xrootd/xrootd dependency to 5.6.4
* Update eos-rocksdb dependency to 8.8.1


Bug
----

* [EOS-5657] - Overreplication in EC preventing reading files
* [EOS-5937] - Fix 'EOS command 'evict'/'stagerrm' not deleting files on FST'
* [EOS-5965] - FUSEX: TSAN data race on setting pid in shared mdx object
* CONSOLE/MGM: Fix EOS command evict/stagerrm not deleting files on FSTs [CTA]

New Feature
------------

* [EOS-5511] - suggestion: rate limit on errors


Improvement
------------

* [EOS-5718] - Fsck request to repair overreplicated files in EC
* [EOS-5919] - Disable fallocate on FSTs when filesystem != XFS by default


``v5.2.3 Diopside``
==========================

2023-12-13

Bug
----

* FST: Http chunk upload - avoid infinite loop for misbehaving clients


``v5.2.2 Diopside``
==========================

2023-11-08

Bug
----

* MGM: Make sure token information is passed to all namespace operations
* MGM: Avoid re-entrant lock in space ls
* SPEC: Add eos-grpc-gateway as an explicit requirement


``v5.2.1 Diopside``
==========================

2023-11-06

Bug
----

* [EOS-5849] - MGM crash, possibly around eos::QuarkHierarchicalView::getUriInternal()
* [EOS-5858] - FlatScheduler: groups are not retried
* [EOS-5861] - MGM crash (corrupted free memory?)
* [EOS-5862] - Files with strange state after editing on two places at the same time via FUSE
* [EOS-5866] - Invalid NS entry when a file is renamed on top of a hard-link with recycle bin enabled
* [EOS-5872] - NS: IFileMD::unlinkLocation() takes a read lock instead of a write lock
* [EOS-5895] - MGM memory increase (EOSHOMEs)
* [EOS-5902] - XrdHttp access throws 500 when file name contains a '#'
* [EOS-5903] - Left over fst.ioping.XXXX files on FSTs
* [EOS-5904] - Fix unsafe modification in Qdb Master logging
* [EOS-5906] - 5.2 FST don't start because of benchmark files irritating LevelDB check code

Improvement
------------

* [EOS-5792] - Document the possibility of moving fs between nodes in the help and the eos official documentation
* [EOS-5894] - MGM memory increase with aggressive parameters for balancing


``v5.2.0 Diopside``
==========================

2023-10-10

Note
----

* Update dependency to eos-xrootd-5.6.2 that matches XRootD-5.6.2.
* New eos-grpc-1.56.1 dependency that obsoletes any previous eos-protobuf3 packages.


Bug
----

* [EOS-5429] - [TAPE REST API] Modify STAGE polling (GET) logic to take into account files not queued on CTA
* [EOS-5680] - MQ overloaded when deleting a large number of EC files
* [EOS-5687] - CtaUtils: GCC12 FTBFS
* [EOS-5694] - chunked upload fails on EOS5 + XrdHTTP
* [EOS-5699] - request retries discarded on RAIN layout
* [EOS-5700] - readv errors ReedSLayout claims corrupted but file is ok
* [EOS-5704] - RAIN layouts don't enable XrdIo read-ahead
* [EOS-5732] - removexattr fails with ENOENT when trying to remove any of the extended attributes from a created file
* [EOS-5784] - /etc/cron.d/eos-reports : do not use "bc"
* [EOS-5791] - Force physical space info for xrdfs spaceinfo command not working
* [EOS-5798] - FST abort() on "no manager name" shutdown: "terminate called without an active exception"
* [EOS-5825] - eosxd heartbeat stuck, duration slowly rising (maybe mdcflush deadlock)
* [EOS-5826] - eosxd rising heartbeat time, suspected mdx left locked by exited thread
* [EOS-5832] - FUSEX crash around cap::capx::lifetime(this=0x0)
* [EOS-5842] - FUSEX: throw in data::datax::attach
* [EOS-5843] - Wrong quota checks when recycling directories with EC files
* [EOS-5855] - Cannot remove access limits already introduced by username

New Feature
------------

* [EOS-5613] - Store in xattr who deleted a file
* [EOS-5716] - [eoscp] Create JSON output in addition to the text output
* [EOS-5857] - Add support for HTTP REST API via grpc-gateway


Task
----

* [EOS-5530] - Send fid as string to CTA
* [EOS-5856] - Libmicrohttpd support disabled by default

Improvement
------------

* [EOS-5537] - RS layouts don't use read-ahead anymore
* [EOS-5703] - Modifications to eos `evict`/`stagerrm` command
* [EOS-5707] - eos-config-inspect dump: allow to choose a particular config backup
* [EOS-5734] - eos recycle -m, revert usage of underscore on keys
* [EOS-5739] - RFE: honour sys.app.lock also when serving flock operations via FUSE
* [EOS-5779] - EOS: server rpm upgrades shouldn't affect quarkdb
* [EOS-5819] - Forbid quota set cli on recycle bin
* [EOS-5831] - Add Birthtime vs Accesstime distributions to inspector output
* [EOS-5840] - Add 'du' command to CLI


``v5.1.30 Diopside``
==========================

2023-09-27

Bug
---
* [EOS-5834] - Corrected MGM Namespace mutex tracking

New feature
-----------

* MGM: add 'eos ns benchmark' command to run inside the MGM a multithreaded benchmark

``v5.1.29 Diopside``
==========================

2023-09-14

Bug
----

* [EOS-5771] - HTTP transfers of a file with no disk replicas create a zero-length file
* [EOS-5813] - Show physical space info for xrdfs spaceinfo query
* [EOS-5818] - FST crash in eos::fst::FmdConverter::ConvertFS

Improvement
-----------

* [EOS-5530] - Send fid as string to CTA
* [EOS-5822] - Implement JSON output for eoscp command


``v5.1.28 Diopside``
==========================

2023-09-01

New Feature
-----------

* [EOS-5803] - Introduce New groupbalancer engine - freespace which balances on
  absolute freespace Additionally blocklisting groups is now supported in this
  engine.

``v5.1.27 Diopside``
==========================

2023-08-04

Note
----

* Pin down the eos-grpc dependency package version to 1.41.0 to better control the update process in the future.

Bug
---

* [EOS-5763] - eosxd: occasional very large max-inode-lock-ms reported
* [EOS-5776] - Blocked IO measurement can be wrong in case of multithreaded readers on same inode
* [EOS-5768]: File write recovery can lead to file loss
* FUSEX: put back md-cache auto-cleanup on umount, which was removed since 5.1.25


``v5.1.26 Diopside``
==========================

2023-07-26

Bug
---

* FUSEX: protect against inserting md objects with ino=0
* FUSEX: check the md err code of entries returned by the server before using
* FUSEX: add sanity check to not dump a swapped-out meta-data object which is in the LRU list
* FUSEX: avoid writing into swapped-out MD objects
* FUSEX: remove dead code deleting old cache entries


``v5.1.25 Diopside``
==========================

2023-07-20

Bug
----

* [EOS-5753] - Crash in LRU remove function
* [EOS-5754] - cp -a gives "preserving times for .. : Invalid argument" - negative accesstime?
* [EOS-5748] - MGM: Disable TPC timeout estimates as this can lead to corruption of RAIN
  stripes for slow transfers - temporary workaround.


``v5.1.24 Diopside``
==========================

2023-07-14

Bug
----

* [EOS-5652] - eosxd abrtd reports from lxplus
* [EOS-5480] - eosxd crash under count() / metad::lookup() / EosFuse::lookup()
* [EOS-5486] - eosxd crash with SIGABRT
* [EOS-5667] - eosxd abtrd reports from lxplus705
* [EOS-5668] - Input/output error on FUSE mount, client ok
* FUSEX: don't return EFAULT with invalid statvfs responses
* FUSEX: avoid some further concurrent access to md attr field


``v5.1.23 Diopside``
==========================

Bug
----

* [EOS-5695] - some Fsts not booting into EOS after upgrade to 5
* [EOS-5696] - Allow 0-sized CTA files to be deleted from EOS namespace
* [EOS-5699] - request retries discarded on RAIN layout

New Feature
------------

* [EOS-5697] - [eoscp] Add checksum comparison between source and destination


``v5.1.22 Diopside``
==========================

2023-05-24

Bug
----

* COMMON: Serialize calls to setgrent/getgrent/endgrent since they are not thread-safe and can cause a crash


``v5.1.21 Diopside``
==========================

2023-05-24

Bug
----

* COMMON: Fix handling of eos token when passed as HTTPS bearer authorization header


``v5.1.20 Diopside``
==========================

2023-05-10

This release is based on eos-xrootd-5.5.10/xrootd-5.5.5

Bug
---
* This release updates to using eos-xrootd-5.5.10 which includes
  a fix for a regression when higher fdlimits are needed


``v5.1.19 Diopside``
==========================

2023-05-10

This release is based on eos-xrootd-5.5.9/xrootd-5.5.5

Bug
---
* MGM: Do special handling for HEAD requests

Improvement
------------
* [EOS-5658] - support external host/port alias for FSTs


``v5.1.18 Diopside``
==========================

2023-05-08

Bug
----

* SPEC: Fix dependency to point to eos-xrootd-5.5.9/xrootd-5.5.5


``v5.1.17 Diopside``
==========================

2023-05-08

Bug
---

* [EOS-5515] - EC file with undrained stripes that looks fine
* [EOS-5612] - Recycle bin setting change disables cleanup
* [EOS-5633] - Eos inspector: Considers a space already deleted
* [EOS-5601] - eos cp: Fix memory leaks in eos_roles_opaque
* FUSEX: fix permission denied errors for slow MGM requests
* FUSEX: fix ctime setting in eosxd3, enable write-back cache
* FUSEX: fix blocked statistic output when backen-end waits for a flush

Improvement
------------
* [EOS-5563] - add monitoring format to `eos fsck stat`
* [EOS-5626] - Converter - Rain file failed to convert (100GB)
* [EOS-5641] - Have Macaroons take into account vid VOMS mapping when determining client identit
* DOC: refactor documentation for Diopside releases


``v5.1.16 Diopside``
==========================

2023-04-04

Bug
----

* COMMON: Don't reset the current vid identity when handling KEYS mapping
  unless we actually have a hit in the map. This was breaking the vid mapping
  for gsi/http with voms extensions that have the endorsements field in the
  XrdSecEntity populated and this was interpreted as a key.


``v5.1.15 Diopside``
=========================

2023-03-27


Note
----

* Update dependency to eos-xrootd-5.5.8 which also matches XRootD-5.5.4

Bug
----

* [EOS-5577] - MGM crash in eos::mgm::GrpcWncServer::RunWnc()
* [EOS-5587] - jwt::decode might throw an exception
* [EOS-5600] - eos group ls outputs wrong filled stats


New Feature
------------

* [EOS-5588] - Allow HTTPS gateway functionality to use key entries

Task
----

* [EOS-5522] - Drain status stays in `expired` after setting fs in rw.
* [EOS-5530] - Send fid as string to CTA

Improvement
-----------

* [EOS-5578] - Balancer/Drainer/Recycler: reduce sleep info logging
* [EOS-5592] - Disabling oauth did not actually disabled it


``v5.1.14 Diopside``
=========================

2023-03-14

Bug
----

* [EOS-2520] - FST abort (coredump) on shutdown, "EPoll: Bad file descriptor polling for events"
* [EOS-5554] - Deadlock while setting acls recursive

New Feature
------------

* [EOS-5571] - Add atime to eos-ns-inspect tool
* [EOS-5573] - Show if namespace is locked-up
* [EOS-5576] - MGM: fileinfo -j does not output the file' status


``v5.1.13 Diopside``
=========================

2023-03-06

Bug
----

* [EOS-5546] - MGM: IoStat fprintf() stuck
* [EOS-5555] - FST segfaults around qclient::QSet::srem
* [EOS-5559] - EOS HTTP REST API - no JSON output if authentication is done with Bearer token

New features
------------
* [EOS-5561] - Create "eos df" command


``v5.1.12 Diopside``
=========================

2023-02-28

Bug
----

* [EOS-5526] - User Sessions count seems to be wrong
* [EOS-5534] - LRU should not walk down the recycle bin and apply policies
* [EOS-5535] - LRU tries to delete all directories having an empty deletion policy
* [EOS-5542] - Error when accessing directories with wildcards

Improvement
------------

* [EOS-5536] - LRU code has still in-memory namespace code


``v5.1.11 Diopside``
=========================

2023-02-15


Bug
----

* [EOS-5516] - Dangling files (possibly) after container is removed
* [EOS-5520] - eos CLI group resolution changed - INC3372876
* [EOS-5523] - eosxd recovery failing

Improvement
------------

* [EOS-5524] - Allow https gateway nodes to provide x-forwarded-for headers


``v5.1.10 Diopside``
=========================

2023-02-07

Note
----

* Update dependency to eos-xrootd-5.5.7 which also matches XRootD-5.5.2

Bug
----

* [EOS-5386] - iostat reports are not processed fast enough

Improvements
------------

* MGM: Make central balancer configurable at runtime
* FST: Chunk fsck requests to at most 50k entries per request
* MGM: enable hide-version also when heartbrate has been changed


``v5.1.9 Diopside``
=========================

2023-01-24


Bug
----

* [EOS-5487] - sticky bit on version folders makes Recycler not able to clean the files on the recycle bin.
* [EOS-5488] - New Year's crashes on all projects and homes
* [EOS-5489] - PropFind fails when namespace mappings should apply
* [EOS-5494] - eosxd looping when cleaning write queue
* [EOS-5495] - FST crashing while doing LevelDB->ext_attr conversion on a (not) broken (enough) disk
* [EOS-5498] - All 0 size files are marked as missing when using xattr fmd


New Feature
------------

* [EOS-5209] - Fsck removal should just move stripes to a quarantine directory


Improvement
------------

* [EOS-5501] - Allow black and whitelisting of token vouchers (ids)


``v5.1.8 Diopside``
=========================

2022-12-14

Note
----

* Update dependency eos-xrootd-5.5.5
* Includes an important fix for HTTP TPC PULL transfers.

Bug
----

* [EOS-5467] - Inspector aggregates results instead of resetting the current scan
* MGM: Add regfree in FuseServer regex usage to avoid memory leak
* MGM: Unlock the Access mutex when delaying a client to not get problems to get a write lock


Improvement
-----------

* [EOS-5478] - Invert Stall logic to check first user limits and then catch-all rules


``v5.1.7 Diopside``
=========================

2022-12-12

Bug
----

* [EOS-5474] - Conversion breaks files with FMD info in xattrs

Improvement
------------

* [EOS-5469] - Allow to select secondary groups with kerberos authentication and implement AC checks for secondorary groups
* [EOS-5471] - Add atime to EOS
* [EOS-5458] - Setting a namespace xattr might fail for wopi


``v5.1.6 Diopside``
=========================

2022-12-05

Bug
----

* [EOS-5467] - Inspector aggregates results instead of resetting the current scan

Improvement
------------

* [EOS-5465] - Shoe FUSE application name in 'fusex ls'
* [EOS-5466] - Add Stall / NoStall host lists to access interface


``v5.1.5 Diopside``
=========================

2022-12-02

Bug
----

* MGM: Fix MGM crash when the balancer is configured

Improvement
-----------

* [EOS-5452] - New metric: Provide I/O errors per transfer in report logs
* [EOS-5453] - New metric: Namespace contention calculation in ns stat command
* [EOS-5131] - RFE: honour XRD_APPNAME for xrdcp
* [EOS-5444] - Provide number of stripes in the inspector command
* [EOS-5454] - EOS inspector: Provide layout_id in the list output per fxid
* [EOS-5455] - eos node ls monitoring - Improve sys.uptime value format
* [EOS-5459] - MGM: avoid blocking cleanup ops while user mapping
* [EOS-5464] - Have TPC transfers respect the client tpc.ttl value


``v5.1.4 Diopside``
=========================

2022-11-22

Bug
----

* [EOS-5442] - eosxd crash (on shutdown) under ShardedCache destructor
* [EOS-5446] - Failures in setting thread names


``v5.1.3 Diopside``
=========================

2022-11-16

Bug
----

* [EOS-5162] - Setting ACL does not work when dir ends with whitespace
* [EOS-5433] - GroupBalancer: crash when conversions are scheduled before Converter
* [EOS-5436] - Origin Restriction does not work as expected
* [EOS-5437] - Fix potential leaks in Mapping::getPhysicalIds

New Feature
------------

* [EOS-5145] - Extending lock support
* [EOS-5438] - Don't stall clients when thread pool is exhausted and a rate limit is reached

Improvement
------------

* [EOS-5231] - Allow eos attr set to operate on CIDs
* [EOS-5344] - eos recycle -m: show inode used / max numbers
* [EOS-5401] - Return the inode number in FMD responses for GRPC
* [EOS-5412] - add qclient performance metrics on monitoring format.
* [EOS-5413] -  QClient performance: have last 5m, last 1m, etc metrics
* [EOS-5439] - Add eosxd3 to all builds when fuse3 is available and ship in the RPM


``v5.1.2 Diopside``
=========================

2022-10-04

Bug
----

* [EOS-5399] - FST: Segfaults in FmdConverter
* [EOS-5400] - FST crash in AccountMissing due to null Fmd object

Improvement
------------

* [EOS-3297] - Print the deviation used for the group balancer

New features
------------

* MGM: Add implementation for central group balancer using TPC


``v5.1.1 Diopside``
=========================

2022-09-15

Note
-----

* Update dependency to eos-xrootd-5.5.1
* eosd is now deprecated and there are no more RPM packages provided for it

Bug
----

* [EOS-5347] - EOS token not usable via eosxd
* [EOS-5369] - Occasional error during eoscta test "mismatch between requested fid/fsid and retrieved ones"
* [EOS-5371] - Fix crash of the MGM when listing container entries due to invalidated
               iterators to the ContainerMap/FileMap objects.
* FST: eos-xrootd-5.5.1 fixes a bug in XRootD related to async close functionality
  where the FST would crash if it received another requests for a file which was in
  the process of being closed.

New features
------------

* CTA: Enhance/extend EOS report messages for CTA prepare workflow


``v5.1.0 Diopside``
=========================

2022-09-02

Note
----

* This release comes with XRootD/eos-xrootd 5.5.0 as dependency

Bug
----

* [EOS-5377] - Unhandled exception in the GeoBalancer code
* [EOS-5367] - Fix IoStat initialization when there is no prior data in QuarkDB
* MGM: Fsck: correct the calculation of expected number of stripes in RepairFstXsSzDiff


Improvement
-----------

* [EOS-5380] - Qclient: handle folly warnings
* [EOS-5381] - Fix potential format overflows
* [EOS-5378] - Fix compilation warnings
* FUSEX: Add support for json statistics output

New features
-------------

* FST: Add support for storing file metadata info as extended attributes
  of the raw files on disk rather than using the LevelDB on disk.
  Disabled by default for the moment.


``v5.0.31 Diopside``
=======================

2022-08-12

Bug
----

* FST: Properly detect HTTP transfers and skip async close functionality in
  such cases
* [EOS-5359] - use after free in fusex::client::info
* [EOS-5358] - WNC GRPC unserialized global options


``v5.0.30 Diopside``
=======================

2022-08-11

Bug
---

* [EOS-5355] - System ACLs evaluation overruling logic is incorrect


New Feature
------------

* [EOS-5342] - CREATE cta workflow not triggered when new file created using fusex - DELETE workflow is also missing


Improvement
-----------

* [EOS-5343] - Better enforcement of the scattered placement policy


``v5.0.29 Diopside``
=======================

2022-07-29

Bug
----

* Fix /usr/bin/python dependency on EL8(S) which is no longer provided by any package,
  therefore we need to explicitly use /usr/bin/python3


``v5.0.28 Diopside``
=======================

2022-07-26

Note
----

* This version of EOS is based on an internal release of XRootD namely eos-xrootd-5.4.7

Bug
---

* [EOS-5336] - Lot of EOS FST crash (SIGSEGV) in the EOSALICE instance
* [EOS-5308] - MGM: Potential double free in LDAP initialize
* [EOS-5334] - LDAP connection socket leak
* [EOS-5335] - MGM crash in Fileinfo.cc:97


``v5.0.27 Diopside``
=======================

2022-06-30


Bug
---

* [EOS-5296] - FST segfault around XrdXrootdProtocol::Process2
* [EOS-5314] - segfault around "XrdCl::CopyProcess::CleanUpJobs"
* [EOS-5302] - Iostat domain accounting is broken
* [EOS-5303] - Shared filesystem file registration feature
* [EOS-5308] - MGM: Potential double free in LDAP initialize

Improvement
------------

* [EOS-5317] - Crash in AssignLBHandler with asan
* [EOS-5321] - Allow to define which errors the fsck repair thread works on
* [EOS-5305] - Tape REST API - V1 with an option to deactivate STAGE


``v5.0.26 Diopside``
=======================

2022-06-21


Note
----

* XRootD: Based on eos-xrootd-5.4.5 which fixes a couple for important bugs
  on the xrootd client side.

Bug
----

* [EOS-5302] - Iostat domain accounting is broken
* [EOS-5303] - Shared filesystem file registration feature

Improvements
------------

* MGM: Make fsck start up and shutdown more responsive
* MGM: Add fsck repair procedure for m_mem_sz_diff errors


``v5.0.25 Diopside``
=======================

2022-06-09

Bug
----

* [EOS-5278] - Segmentation fault around eos::mgm::GroupDrainer::scheduleTransfer
* [EOS-5284] - GroupBalancer: spurious logs when no transfers can be scheduled
* [EOS-5286] - Physical quota is not updated when we set EC conversion
* [EOS-5288] - Wrong layout id after conversion operation leading to wrong physical size
* [EOS-5218] - Infinite loop in XrdCl::XRootDMsgHandler::Copy
* MGM: The initial behaviour of xrdfs prepare -s/-a/-e and xrdfs query prepare have been restored

Improvement
------------

* [EOS-5277] - Add LockMonitor class wrapping standard mutex
* [EOS-5282] - Allow converter configuration to persist on restarts
* [EOS-5285] - GroupDrainer: Allow all transfers to be reset
* [EOS-5289] - File truncate can be slow especially for RAIN layouts
* [EOS-5290] - File close operation for RAIN layouts can trigger client timeouts
* MGM: Tape REST API v0.1 release - Support for ArchiveInfo and Release
  functionality + discovery endpoint
* MISC: Allow the eos-iam-mapfile tool to deal with DNs containing commas


``v5.0.24 Diopside``
=======================

2022-05-27

Bug
---

* [EOS-3713] - sys.eos.mdino should not use old-style inodes
* [EOS-5230] - Keep xattrs when restoring versions
* [EOS-5269] - Certain FSes not picked up by the group drainer

Improvement
-----------

* [EOS-5263] - groupmod is hard limited to 256 groups
* [EOS-5267] - Provide timestamp in eos convert list failed errors


``v5.0.23 Diopside``
=======================

2022-05-16

Note
----

* This release uses eos-xrootd-5.4.4 which is based on XRootD-5.4.3-rc3.

Bug
----

* [EOS-5246] - replica show 'error_label=none' while having checksum mismatch.

Improvement
------------

* [EOS-5184] - Add RedirectCollapse to XrdMgmOfs::Redirect responses
* [EOS-5198] - Add few log lines to MasterLog


``v5.0.22 Diopside``
=======================

2022-05-06

Improvements
------------

FUSEX: Refactoring async response handling


``v5.0.21 Diopside``
=======================

2022-05-06

Notes
------

* Note: this is a scratch build on top of XRootD-5.4.3-RC1 trying to test a bug fix concerning vector reads
* Update dependency to XRootD-5.4.3-RC1



``v5.0.20 Diopside``
=======================

2022-05-03

Improvements
------------

MGM: Improve fsck handling for rain files with rep_diff_n errors
MGM: Add extra logging in fsck and be more defensive when handling
unregistered stripes
MGM: Group drainer prune transfers only once every few minutes
FST: Silence stat errors for TPC transfers during preparation stages


``v5.0.19 Diopside``
=======================

2022-05-02

Bug
---

* MGM: Fix race condition in Converter which can lead to wrong metadata stored
  in leveldb for converted files.
* MGM: Fix wrong computation of number of stripes for RAIN layout
* [EOS-5199] - Metadata (xattrs) is lost when creating new versions
* [EOS-5219] - eos fsck report json output does not reflect command line options -l and -i
* [EOS-5224] - No update is performed when adding a new member to an e-group in EOSATLAS


New Feature
-----------

* [EOS-5178] - Implement Group Drain
* [EOS-5225] - Have a useful GroupDrain Status


``v5.0.18 Diopside``
=======================

2022-04-22

Bug
----

* [EOS-5197] - Deleting an xattr via console does not delete the key
* [EOS-5199] - Metadata (xattrs) is lost when creating new versions
* MGM: Fix crash in debug message when Env object is null for Access method

New Feature
------------

* [EOS-5215] - Fsck handle stripe size inconsistencies for RAIN layouts


Improvement
------------

* [EOS-4955] - Add project quota tests as a part of CI
* MGM: Iostat performance improvements for summary output
* MGM: Iostat make extra tables optional by default and add separate
  flag for displaying them.


``v5.0.17 Diopside``
=======================

2022-04-13

Note
----

* This version includes add the fixes up to 4.8.82.

Improvement
------------

* [EOS-5201] - Allow for more fine grained IO policies
* [EOS-5204] - Only create files  via FUSEX if there is inode and volume quota and physical space available
* [EOS-5205] - Distinguish writable space and total space
* [EOS-5206] - Don't allow to set quota volume lower than the minimum fuse quota booking size


``v5.0.16 Diopside``
=======================

2022-03-29

Bug
----

* [EOS-5181] - Slave to Master redirection creates IO errors on FUSEx mounts
* [EOS-5176] - Make OAuth tolerant to self-signed//invalid certificates used by identity provider

Improvement
-----------

* MGM: Add protection against multi-source retry for RAIN layouts
* MGM: Rewrite of the IoStat implementation for better accuracy
* MGM: Remove dependency on eos-scitokens and use the library provided by XRootD framework
* DOC: Update documentation concerning the MGM configuration for SciTokens support
* NS: QuarkSyncTimeAccounting - removed namespace lock usage

New feature
-----------

* MGM: Add support for eos tokens over https


``v5.0.15 Diopside``
=======================

2022-03-22

Note
-----

* Includes all the changes from 4.8.79

Bug
----

* FUSEX: never keep the deletion mutex when destroying an upload proxy because
  the destructor still needs a free call back thread to use HandleResponse
* [EOS-5153] - EC file written via FUSEx - mismatching checksum
* [EOS-5167] - MGM segv in a non-tape enabled instance



``v5.0.14 Diopside``
=======================

2022-03-14

Bug
----

* [EOS-5090] - convert clear is not a admin command
* [EOS-5133] - node ls -b does not remove the domain names
* FUSEX: Fix deadlocks and race-conditions reported by TSAN

Improvement
------------

* [EOS-5108] - workaround: drop forced automount expiry on FUSEX updates
* [EOS-5126] - [eos-ns-inspect] Complement `stripediff` output


``v5.0.13 Diopside``
=======================

2022-02-15

Note
----

* Includes all the changes from 4.8.76

Bug
---

* [EOS-5110] - Consolidate Access control in GRPC MD, MDSTreaming
* [EOS-5116] - Workaround for XrdOucBuffPool bug
* [EOS-5118] - eos-ns-inspect scan is initializing maxdepth to 0, even if not used
* [EOS-5119] - Deadlock scenario in eosxd

Improvement
-----------

* [EOS-5111] - Groupbalancer: newly introduced fields may not have a sane value
* [EOS-5120] - io stat tag totals


``v5.0.12 Diopside``
=======================

2022-02-04

Note
----

* Identical to 5.0.11 but re-tagged due to Koji issues


``v5.0.11 Diopside``
=======================

2022-02-04

Bug
----

* [EOS-5105] - eosxd crash in cap::quotax::dump


``v5.0.10 Diopside``
=======================

2022-02-02

Note
-----

* This release includes all the changes from 4.8.74 release

Bug
----

* [EOS-5069] - filesystem status in "rw + failed"
* [EOS-5070] - Access::ThreadLimit creates re-entrant lock of the access mutex
* [EOS-5095] - Re-entrant lock triggered by out of quota warning

Improvement
------------

* [EOS-5065] - Add create-if-not-exists option in GRPC
* [EOS-5076] - Extend iotype interfaces to be space/directory defined
* MGM: Fix missing support for cid/cxid and error output for convert command
* WNC: Replaced auxiliary ACL function for fileinfo command

New features
------------

* WNC: Implemented support for EOS-wnc token, convert, fsck and new find commands
* WNC: Changed GRPC streaming mechanism for find, ls and transfer commands


``v5.0.9 Diopside``
=======================

2022-01-12

Bug
----

* COMMON: Avoid segv due to mutex object set to nullptr in RWLock printout
* [EOS-4850] - eosxd crash in destructor under metad::pmap::retrieveWithParentTS()
* [EOS-5057] - Volume quota dispatched to FUSE clients mixes logical and physical bytes


``v5.0.8 Diopside``
=======================

2022-01-06

Note
----

* Note: This release includes all the changes to the 4.8.70 release

Bug
----

* [EOS-5039] - Threads with parens in their name cannot access EOS

Improvement
-----------

* [EOS-5029] - Allow to apply rate limiting in recursive (server side) command.
* [EOS-5048] - Support direct IO for high performance read/write use cases


``v5.0.7 Diopside``
=======================

2021-12-01

Note
----

* Release based on XRootD-5.3.4


New features
------------

* WNC: Implemented support for EOS-wnc member, backup, map and archive command



``v5.0.6 Diopside``
=======================

2021-11-16

Note
-----

* Release based on XRootD-5.3.3 which fixes a critical bug concerning "invalid responses"


Bug
----

* ARCHIVE: Avoid trying to set extended attributes which are empty
* [EOS-4995] MGM/CONSOLE: add '-c' option to CLI ls to show also the checksum for a listing
* CTA: Fixed FST crash when connecting to misconfigured ctafrontend endpoint


``v5.0.5 Diopside``
=======================

2021-11-04

Bug
----

OSS: Avoid leaking file descriptors for xsmap files which are deleted in the meantime
MGM: Skip applying fsck config changes at the slave as these will be properly


``v5.0.4 Diopside``
=======================

2021-10-27


Bug
----

* SPEC: Make sure both libproto* and libXrd* requirements are excluded when
  building the eos packages since these come from internally build rpms like
  eos-xrootd and eos-protobuf3 which don't expose the library so names so that
  they can be installed on a machine along with the official rpms for the
  corresponding packages if they exist.
* MGM: Avoid that a slave MGM applies an fsck configuration change in a loop

Improvements
------------

* EOS-4967: Add ARM64 support for blake3


``v5.0.3 Diopside``
=======================

2021-10-27


Note
----

* This version is based on XRootD 5.3.2 that addresses some critical bug observed
  in the previous version for XRootD.

Bug
----

* MGM: Fix GRPC IPv6 parsing
* [EOS-4963] - FST: Reply with 206(PARTIAL_CONTENT) for partial content responses
* [EOS-4962] - MGM: Return FORBIDDEN if there is a public access restriction in PROFIND requests
* [EOS-4950] - FUSEX: fix race conditions in async callbacks with respect to proxy object deletions
*

New features
------------

* [EOS-4670] - FUSEX: implement file obfuscation and encryption


``v5.0.2 Diopside``
=======================

2021-09-06

Bug
----

* [EOS-4809] - Make eos5 work with XrdMacaroons from XRootD5
* Includes all the fixes from 4.8.65

Improvements
------------

* WNC: Improvements to the EOS-Drive for fileinfo & health command


``v5.0.1 Diopside``
=======================

2021-08-16

New features
-------------

* Comtrade WNC contribution for the server side
* Includes all the fixes from the 4.8.60 release


``v5.0.0 Diopside``
=======================

2021-06-11

Major changes
--------------

* Based on XRootD 5.2.0
* Drop support for in-memory namespace
* Drop support for file based configuration
* Drop support for old high-availability setup
* Make fusex classes compatible with the latest protobuf library
* Integrate QuarkDB as part of the eos release process
