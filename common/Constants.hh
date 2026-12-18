//------------------------------------------------------------------------------
// File: Constants.hh
// Author: Jozsef Makai - CERN
//------------------------------------------------------------------------------

/************************************************************************
 * EOS - the CERN Disk Storage System                                   *
 * Copyright (C) 2018 CERN/Switzerland                                  *
 *                                                                      *
 * This program is free software: you can redistribute it and/or modify *
 * it under the terms of the GNU General Public License as published by *
 * the Free Software Foundation, either version 3 of the License, or    *
 * (at your option) any later version.                                  *
 *                                                                      *
 * This program is distributed in the hope that it will be useful,      *
 * but WITHOUT ANY WARRANTY; without even the implied warranty of       *
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the        *
 * GNU General Public License for more details.                         *
 *                                                                      *
 * You should have received a copy of the GNU General Public License    *
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.*
 ************************************************************************/


#pragma once
#include "common/Namespace.hh"
#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <sys/types.h>

EOSCOMMONNAMESPACE_BEGIN

static constexpr auto TAPE_FS_ID = 65535u;
//! List of Prepare request IDs for this file
static constexpr auto RETRIEVE_REQID_ATTR_NAME = "sys.retrieve.req_id";
//! Last time the Prepare request was actioned
static constexpr auto RETRIEVE_REQTIME_ATTR_NAME = "sys.retrieve.req_time";
//! Counter for multiple staging requests on same file
static constexpr auto RETRIEVE_EVICT_COUNTER_NAME =
  "sys.retrieve.evict_counter";
//! Prepare request failure reason
static constexpr auto RETRIEVE_ERROR_ATTR_NAME = "sys.retrieve.error";
//! Archive request failure reason
static constexpr auto ARCHIVE_ERROR_ATTR_NAME = "sys.archive.error";
//! Archive file ID
static constexpr auto ARCHIVE_FILE_ID_ATTR_NAME = "sys.archive.file_id";
//! Archive storage class
static constexpr auto ARCHIVE_STORAGE_CLASS_ATTR_NAME =
  "sys.archive.storage_class";
//! EOS file btime
static constexpr auto EOS_BTIME = "sys.eos.btime";
//! History of the replica locations added (+fsid) and dropped (-fsid)
static constexpr auto EOS_FS_TRACKING_ATTR = "sys.fs.tracking";
//! Name of the latest atomic upload targeting a file
static constexpr auto EOS_TMP_ATOMIC_ATTR = "sys.tmp.atomic";
//! Prefix of the attributes EOS manages itself, e.g. btime or hard links
static constexpr auto EOS_INTERNAL_ATTR_PREFIX = "sys.eos.";
//! Prefix of the temporary attributes, e.g. a forced ETag
static constexpr auto EOS_TMP_ATTR_PREFIX = "sys.tmp.";
//! Prefix of the attributes the FUSE server keeps about a file, e.g. its state
static constexpr auto FUSEX_ATTR_PREFIX = "sys.fusex.";
//! Prefix of the tape archive attributes, e.g. the archive file id
static constexpr auto ARCHIVE_ATTR_PREFIX = "sys.archive.";
//! Prefix of the attributes CTA sets for its own use, e.g. its request ids
static constexpr auto CTA_ATTR_PREFIX = "sys.cta.";
//! Prefix of the attributes tracking the tape retrievals of a file
static constexpr auto RETRIEVE_ATTR_PREFIX = "sys.retrieve.";
//! CTA internal objectsore id for archive requests
static constexpr auto CTA_OBJECTSTORE_ARCHIVE_REQ_ID_NAME =
  "sys.cta.archive.objectstore.id";
//! CTA internal objectstore id for prepare requests
static constexpr auto CTA_OBJECTSTORE_REQ_ID_NAME = "sys.cta.objectstore.id";
// Workflow names
static constexpr auto RETRIEVE_WRITTEN_WORKFLOW_NAME = "retrieve_written";
static constexpr auto RETRIEVE_FAILED_WORKFLOW_NAME = "sync::retrieve_failed";
static constexpr auto ARCHIVE_FAILED_WORKFLOW_NAME = "sync::archive_failed";
static constexpr auto WF_CUSTOM_ATTRIBUTES_TO_FST_EQUALS = "=";
static constexpr auto WF_CUSTOM_ATTRIBUTES_TO_FST_SEPARATOR = ";;;";
//! CernBox behavior that forbids synchronization (read) of files already
//! opened in RW mode. By default disabled, enable by setting to "1", "on" or "true".
static constexpr auto FST_CBOX_FORBID_RW_SYNC = "cbox_forbid_rw_sync";
//! Max rate in MB/s at which the scanner should run
static constexpr auto SCAN_IO_RATE_NAME = "scanrate";
//! Compression workers an FST may run at once. One worker is used per mount.
static constexpr auto COMPRESS_WORKERS_NAME = "compressworkers";
//! Maximum output of one compression worker, in MB/s. 0 leaves it unlimited.
static constexpr auto COMPRESS_RATE_NAME = "compressrate";
//! Time interval after which a scanned filed is rescanned
static constexpr auto SCAN_ENTRY_INTERVAL_NAME = "scaninterval";
//! Time interval after which a scanned rain filed is rescanned
static constexpr auto SCAN_RAIN_ENTRY_INTERVAL_NAME = "scan_rain_interval";
//! Time interval after which the scanner will rerun
static constexpr auto SCAN_DISK_INTERVAL_NAME = "scan_disk_interval";
//! Maximum ns scan rate when it comes to stat requests done against the
//! local disks on the FSTs
static constexpr auto SCAN_NS_RATE_NAME = "scan_ns_rate";
//! Time interval after which the ns scanner will rerun
static constexpr auto SCAN_NS_INTERVAL_NAME = "scan_ns_interval";
//! Time interval after which the alternative checksum computing thread will rerun
static constexpr auto SCAN_ALTXS_INTERVAL_NAME = "scan_altxs_interval";
//! If the altxs synchronization metadata is enabled or not
static constexpr auto ALTXS_SYNC = "altxs_sync";
//! Refresh interval for altxs synchronization metadata
static constexpr auto ALTXS_SYNC_INTERVAL = "altxs_sync_interval";
//! Maximum scan rate for statting requests to the MGM for computing the
//! alternative checksums
static constexpr auto ALTXS_SYNC_RATE = "altxs_sync_rate";
//! Set of scheduling operations a filesystem accepts, see common/FsOps.hh.
//! Authoritative for every scheduling decision; the legacy "configstatus" key
//! is derived from it and kept only for the FST, the geotree engine, the
//! capacity sums and monitoring.
static constexpr auto FS_SCHED_OPS_NAME = "sched.ops";
//! Lifecycle of a filesystem - active, empty or off - which is what gates
//! removal and booting rather than what it will schedule
static constexpr auto FS_LIFECYCLE_NAME = "lifecycle";
//! Whether draining of this filesystem is requested. Its own key so that the
//! request survives a master failover without being inferred from a status.
static constexpr auto FS_DRAIN_REQUESTED_NAME = "drain.requested";
//! Special EOS scheduling group space
static constexpr auto EOS_SPARE_GROUP = "spare";
//! Application lock attribute
static constexpr auto EOS_APP_LOCK_ATTR = "sys.app.lock";
//! Trace attributes
static constexpr auto EOS_DTRACE_ATTR = "sys.dtrace";
static constexpr auto EOS_VTRACE_ATTR = "sys.vtrace";
static constexpr auto EOS_UTRACE_ATTR = "sys.utrace";
//! FST heartbeat key marker, the "stat." prefix makes it transient
static constexpr auto FST_HEARTBEAT_KEY = "stat.heartbeat";
static constexpr auto FST_TRAFFIC_SHAPING_IO_REPORT = "stat.ts.report";
static constexpr auto FST_TRAFFIC_SHAPING_IO_LIMITS = "stat.ts.limits";
static constexpr auto FST_TRAFFIC_SHAPING_ENABLE_TOGGLE = "stat.ts.enabled";
static constexpr auto FST_TRAFFIC_SHAPING_STATS_THREAD_PERIOD = "stat.ts.period";
static constexpr auto FST_TRAFFIC_SHAPING_DETAIL_LEVEL = "stat.ts.detail_level";

static constexpr auto TRAFFIC_SHAPING_POLICIES_CONFIG = "traffic_shaping::policies";
static constexpr auto TRAFFIC_SHAPING_ENABLE_CONFIG = "traffic_shaping::is_enabled";
static constexpr auto TRAFFIC_SHAPING_THREAD_PERIODS = "traffic_shaping::thread_periods";
static constexpr uint32_t TRAFFIC_SHAPING_THREAD_PERIOD_MIN_MS = 50;
static constexpr uint32_t TRAFFIC_SHAPING_THREAD_PERIOD_MAX_MS = 3000;
static constexpr uint32_t TRAFFIC_SHAPING_FST_IO_STATS_REPORT_PERIOD_DEFAULT_MS = 200;
static constexpr size_t TRAFFIC_SHAPING_FST_IDENTITY_MAX_BYTES = 1024;
static constexpr size_t TRAFFIC_SHAPING_FST_REPORT_MAX_SERIALIZED_BYTES = 4 * 1024 * 1024;
static constexpr size_t TRAFFIC_SHAPING_FST_CONFIG_MAX_ENCODED_BYTES = 8 * 1024 * 1024;
static constexpr size_t TRAFFIC_SHAPING_FST_CONFIG_MAX_DECODED_BYTES = 6 * 1024 * 1024;
static constexpr size_t TRAFFIC_SHAPING_FST_CONFIG_MAX_ENTRIES = 32768;
static constexpr size_t TRAFFIC_SHAPING_FST_CONFIG_VALUE_MAX_BYTES = 4096;
static constexpr size_t TRAFFIC_SHAPING_POLICY_CONFIG_MAX_BYTES = 4 * 1024 * 1024;
static constexpr size_t TRAFFIC_SHAPING_POLICY_MAX_ENTITIES = 2048;
static constexpr auto TRAFFIC_SHAPING_DETAIL_LEVEL_CONFIG =
    "traffic_shaping::detail_level";
static constexpr auto TRAFFIC_SHAPING_DETAIL_LEVEL_AGGREGATE = "aggregate";
static constexpr auto TRAFFIC_SHAPING_DETAIL_LEVEL_FILESYSTEM = "fs";
static constexpr auto TRAFFIC_SHAPING_DETAIL_LEVEL_AUTO = "auto";
static constexpr auto TRAFFIC_SHAPING_DETAIL_LEVEL_MANUAL = "manual";
static constexpr auto TRAFFIC_SHAPING_DETAIL_AUTO_CONFIG = "traffic_shaping::detail_auto";
static constexpr auto TRAFFIC_SHAPING_DETAIL_AUTO_LOW_CARDINALITY_CONFIG =
    "traffic_shaping::detail_auto_low_cardinality";
static constexpr auto TRAFFIC_SHAPING_DETAIL_AUTO_HIGH_CARDINALITY_CONFIG =
    "traffic_shaping::detail_auto_high_cardinality";
static constexpr auto TRAFFIC_SHAPING_LIMITS_ENABLED_CONFIG =
    "traffic_shaping::limits_enabled";
static constexpr auto TRAFFIC_SHAPING_RESERVATIONS_ENABLED_CONFIG =
    "traffic_shaping::reservations_enabled";
static constexpr auto TRAFFIC_SHAPING_CONTROLLER_MIN_LIMIT_CONFIG =
    "traffic_shaping::controller_min_limit";
static constexpr auto TRAFFIC_SHAPING_MAX_DELAY_CONFIG = "traffic_shaping::max_delay_ms";
static constexpr auto TRAFFIC_SHAPING_IO_PRESSURE_THRESHOLD_CONFIG =
    "traffic_shaping::io_pressure_threshold";
static constexpr auto TRAFFIC_SHAPING_ACTIVE_NODE_RATE_THRESHOLD_CONFIG =
    "traffic_shaping::active_node_rate_threshold";
static constexpr auto TRAFFIC_SHAPING_GARBAGE_COLLECTION_IDLE_CONFIG =
    "traffic_shaping::gc_idle_seconds";

//! ADM uid and gid
static constexpr uid_t ADM_UID = 3;
static constexpr gid_t ADM_GID = 4;

//! Default-space switch for per-file read and update byte accounting.
//! Accepted values are 1, true, 0 and false. Unset means disabled.
static constexpr auto SPACE_ACCOUNT_READS = "account.reads";
//! Default-space switch for the whole instance: a Microsoft Office save over
//! FUSE keeps the versions of the document. Accepted values are on and off.
static constexpr auto SPACE_FUSEX_OFFICE_VERSIONS = "fusex.officeversions";
//! Backend space config: name of the linked read-through cache space
static constexpr auto SPACE_CACHE_SPACE_NAME = "cachespace";
//! Cache space config: low watermark (used-bytes percent, 0-100)
static constexpr auto SPACE_CACHE_LOW_WATERMARK_NAME = "cache.low_watermark";
//! Cache space config: high watermark (used-bytes percent, 0-100)
static constexpr auto SPACE_CACHE_HIGH_WATERMARK_NAME = "cache.high_watermark";
//! Default cache watermarks (percent of filesystem capacity used)
static constexpr auto SPACE_CACHE_LOW_WATERMARK_DEFAULT = "70";
static constexpr auto SPACE_CACHE_HIGH_WATERMARK_DEFAULT = "85";

//------------------------------------------------------------------------------
//! Application tags of the traffic EOS generates for itself
//!
//! The application an IO request belongs to is reported by "eos.app" and shown
//! per application by "eos io stat -x". Everything EOS schedules on its own
//! behalf - draining, balancing, conversion, fsck - names itself
//! "eos/<subsystem>", so that one prefix tells internal traffic apart from the
//! client applications listed next to it. The subsystem is one lowercase word,
//! with "-" between words where a name needs two.
//------------------------------------------------------------------------------
//! Prefix marking traffic EOS generates for itself, see InternalAppTag
static constexpr std::string_view EOS_APP_PREFIX = "eos/";
//! Draining a filesystem
static constexpr std::string_view EOS_APP_DRAIN = "drain";
//! Balancing between the filesystems of a group
static constexpr std::string_view EOS_APP_BALANCER = "balancer";
//! Balancing between the scheduling groups of a space
static constexpr std::string_view EOS_APP_GROUP_BALANCER = "groupbalancer";
//! Balancing between geotags
static constexpr std::string_view EOS_APP_GEO_BALANCER = "geobalancer";
//! Draining a whole scheduling group
static constexpr std::string_view EOS_APP_GROUP_DRAINER = "groupdrainer";
//! Converting a file to another layout, the default of the converter engine
static constexpr std::string_view EOS_APP_CONVERTER = "converter";
//! Repairing an inconsistency found by fsck
static constexpr std::string_view EOS_APP_FSCK = "fsck";
//! Scanning the disk for inconsistencies, on the FST
static constexpr std::string_view EOS_APP_FSCK_SCAN = "fsck-scan";

//------------------------------------------------------------------------------
//! Get the application tag naming one of EOS's own subsystems
//!
//! @param subsystem subsystem name, one of the EOS_APP_* constants
//!
//! @return application tag, "eos/<subsystem>"
//!
//! @note idempotent: a tag that already carries the prefix is returned as it
//!       is, so a caller passing a full tag cannot end up with "eos/eos/..."
//------------------------------------------------------------------------------
inline std::string
InternalAppTag(std::string_view subsystem)
{
  if (subsystem.compare(0, EOS_APP_PREFIX.length(), EOS_APP_PREFIX) == 0) {
    return std::string(subsystem);
  }

  return std::string(EOS_APP_PREFIX).append(subsystem);
}

//------------------------------------------------------------------------------
//! Check whether an application tag names traffic EOS generates for itself
//!
//! @param app application tag, as reported by "eos.app"
//!
//! @return true if this is internal traffic, false for a client application
//------------------------------------------------------------------------------
inline bool
IsInternalApp(std::string_view app)
{
  return (app.compare(0, EOS_APP_PREFIX.length(), EOS_APP_PREFIX) == 0);
}

//------------------------------------------------------------------------------
//! Check whether an application tag names traffic that must not move the
//! per-file byte counters: draining, balancing, and layout conversion
//!
//! @param app application tag, as reported by "eos.app" / "sec.app"
//!
//! @return true for filesystem and group drain, the filesystem, group and geo
//!         balancers, and the converter
//------------------------------------------------------------------------------
inline bool
IsFileCounterExemptApp(std::string_view app)
{
  return (app == InternalAppTag(EOS_APP_DRAIN)) ||
         (app == InternalAppTag(EOS_APP_GROUP_DRAINER)) ||
         (app == InternalAppTag(EOS_APP_BALANCER)) ||
         (app == InternalAppTag(EOS_APP_GROUP_BALANCER)) ||
         (app == InternalAppTag(EOS_APP_GEO_BALANCER)) ||
         (app == InternalAppTag(EOS_APP_CONVERTER));
}

//------------------------------------------------------------------------------
//! Take the internal traffic prefix off an application tag a client chose for
//! itself. Only EOS's own engines may name themselves "eos/<subsystem>", see
//! VirtualIdentity::IsInternalEngine - a client that types the prefix anyway
//! keeps the name it picked, without it, rather than having its request
//! refused over a label.
//!
//! @param app application tag, as the client spelled it
//!
//! @return application tag with every leading "eos/" removed
//------------------------------------------------------------------------------
inline std::string
StripInternalAppPrefix(std::string_view app)
{
  while (IsInternalApp(app)) {
    app.remove_prefix(EOS_APP_PREFIX.length());
  }

  return std::string(app);
}

//! Space config: instance encryption key used to encrypt files created in
//! this space whenever the client did not provide a key of its own
static constexpr auto SPACE_ENCRYPTION_KEY_NAME = "encryptionkey";

//! Configuration keys holding secrets - their values are replaced by a
//! fingerprint in every display and log. Add new secret keys here.
static constexpr std::array<std::string_view, 1> SECRET_CONFIG_KEYS{
    SPACE_ENCRYPTION_KEY_NAME};

//! Opaque (CGI) tags carrying secrets - masked as '<tag>=<...>' wherever an
//! opaque string is logged. Add new secret tags here.
static constexpr std::array<std::string_view, 7> SECRET_OPAQUE_TAGS{
    "cap.msg", "cap.sym",      "authz", "mgm.obfuscate.key", "mgm.encryption.key",
    "eos.key", "mgm.cmd.proto"};

EOSCOMMONNAMESPACE_END
