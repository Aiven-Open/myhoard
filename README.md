# MyHoard [![Build Status](https://github.com/aiven/myhoard/workflows/Build%20MyHoard/badge.svg?branch=master)](https://github.com/aiven/myhoard/actions) [![Codecov](https://codecov.io/gh/aiven/myhoard/branch/main/graph/badge.svg?token=nLr7M7hvCx)](https://codecov.io/gh/aiven/myhoard)

MyHoard is a daemon for creating, managing and restoring MySQL backups.
The backup data can be stored in any of the supported cloud object storages.
It is functionally similar to [pghoard](https://github.com/aiven/pghoard)
backup daemon for PostgreSQL.

**This project is now in read-only mode and will not receive further updates.**

# Features

- Automatic periodic full backup
- Automatic binary log backup in near real-time
- Cloud object storage support (AWS S3, Google Cloud Storage, Azure)
- Encryption and compression
- Backup restoration from object storage
- Point-in-time-recovery (PITR)
- Automatic backup history cleanup based on number of backups and/or backup age
- Purging local binary logs once they're backed up and not needed by other
  MySQL servers (requires external system to provide executed GTID info for the
  standby servers)
- Almost no extra local disk space requirements for creating and restoring
  backups
- Incremental backups

Fault-resilience and monitoring:

- Handles temporary object storage connectivity issues by retrying all
  operations
- Metrics via statsd using [Telegraf® tag extensions](https://github.com/influxdata/telegraf/tree/master/plugins/inputs/statsd)
- Unexpected exception reporting via Sentry
- State reporting via HTTP API
- Full internal state stored on local file system to cope with process and
  server restarts

# Overview

There are a number existing tools and scripts for managing MySQL backups so
why have yet another tool? As far as taking a full (or incremental) snapshot of
MySQL goes, [Percona XtraBackup](https://www.percona.com) does a very
good job and is in fact what MyHoard is using internally as well. Where things usually get
more complicated is when you want to back up and restore binary logs so that
you can do point-in-time recovery and reduce data loss window. Also, as good
as Percona XtraBackup is for taking and restoring the backup you still need
all sorts of scripts and timers added around it to actually execute it and if
anything goes wrong, e.g. because of network issues, it's up to you to retry.

Often binary log backup is based on just uploading the binary log files using
some simple scheduled file copying mechanism and restoring them is left as an
afterthought, usually just comprising of "download all the binlogs and then
use mysqlbinlog to replay them". In addition to not having proper automation
to do this to ensure it is repeatable and safe this approach also does not work
in some cases: In order for binary log restoration with mysqlbinlog to be safe
you need to have all binary logs on local disk. For change heavy environments
this may be much more than the size of the actual database and if server disk
is adjusted based on the database size the binary logs may simply not fit on
the disk.

MyHoard uses an alternative approach for binary log restoration, which is based
on presenting the backed up binary logs as relay logs in batches via direct
relay log index manipulation and having the regular SQL slave thread apply them
as if they were replicated from another MySQL server. This allows applying them
in batches so there's very little extra disk space required during restoration
and this would also allow applying them in parallel (though that requires more
work, currently there are known issues with using `slave-parallel-workers`
value other than 0, i.e. multithreading must currently be disabled).

Existing tooling also doesn't pay much attention to real life HA environments
and failovers where the backup responsibilities need to be switched from one
server to another and getting uninterrupted sequence of backed up transactions
that can be restored to any point in time, including the time around the
failover. This requires something much more sophisticated than just blindly
uploading all local binary logs.

MyHoard aims to provide a single solution daemon that takes care of all of your
MySQL backup and restore needs. It handles creating, managing and restoring
backups in multi-node setups where master nodes may frequently be going away
(either because of rolling forward updates or actual server failure). You just
need to create a fairly simple configuration file, start the systemd service on
the master and any standby servers and make one or two HTTP requests to get the
daemon into correct state and it will start automatically doing the right
things.

# Basic usage

On the very first master after you've initialized MySQL database and started up
MyHoard you'd do this:

```
curl -XPUT -H "Content-Type: application/json" -d '{"mode": "active"}' \
  http://localhost:16001/status
```

This tells MyHoard to switch to active mode where it starts backing up data on
this server. If there are no existing backups it will immediately create the
first one.

On a new standby server you'd first install MySQL and MyHoard but not start or
initialize MySQL (i.e. don't do `mysqld --initialize`). After starting the
MyHoard service you'd do this:

```
curl http://localhost:16001/backup  # lists all available backups
curl -XPUT -H "Content-Type: application/json" \
  -d '{"mode": "restore", "site": "mybackups", "stream_id": "backup_id", "target_time": null}' \
  http://localhost:16001/status
```

This tells MyHoard to fetch the given backup, restore it, start the MySQL
server once finished, and switch to observe mode where it keeps on observing
what backups are available and what transactions have been backed up but
doesn't do any backups itself. Because binary logging is expected to be
enabled also on the standby server MyHoard does take care of purging any local
binary logs that contain only transactions that have been backed up. If you
wanted to restore to a specific point in time you'd just give a timestamp like
`"2019-05-22T11:19:02Z"` and restoration will be performed up until the last
transaction before the target time.

If the master server fails for any reason you'd do this on one of the standby
servers:

```
curl -XPUT -H "Content-Type: application/json" -d '{"mode": "promote"}' \
  http://localhost:16001/status
```

This updates the object storage to indicate this server is now the master and
any updates from the old master should be ignored by any other MyHoard
instances. (The old master could still be alive at this point but e.g.
responding so slowly that it is considered to be unavailable yet it might be
able to accept writes and back those up before going totally away and those
transactions must be ignored when restoring backups in the future because they
have not been replicated to the new master server.) After the initial object
storage state update is complete MyHoard switches itself to `active` mode and
resumes uploading binary logs to the currently active backup stream starting
from the first binary log that contains transactions that have not yet been
backed up.

# Requirements

MyHoard requires Python 3.10 or later and some additional components to operate:

- [percona-xtrabackup](https://github.com/percona/percona-xtrabackup)
- [python3-PyMySQL](https://github.com/PyMySQL/PyMySQL)
- [python3-rohmu](https://github.com/aiven/rohmu)
- [MySQL server 8.x+](https://www.oracle.com/mysql/)

Currently MyHoard only works on Linux and expects MySQL service to be managed
via systemd.

MyHoard requires MySQL to be used and configured in a specific manner in order
for it to work properly:

- Single writable master, N read only standbys
- Binary logging enabled both on master and on standbys
- `binlog_format` set to `ROW`
- Global transaction identifiers (GTIDs) enabled
- Use of only InnoDB databases

# Configuration options

`myhoard.json` has an example configuration that shows the structure of the
config file and has reasonable default values for many of the settings. Below
is full list the settings and the effect of each.

**backup_settings.backup_age_days_max**

Maximum age of backups. Any backup that has been closed (marked as final with
no more binary logs being uploaded to it) more than this number of days ago
will be deleted from storage, unless total number of backups is below the
minimum number of backups.

**backup_settings.backup_count_max**

Maximum number of backups to keep. Because new backups can be requested
manually it is possible to end up with a large number backups. If the total
number goes above this backups will be deleted even if they are not older than
`backup_age_days_max` days.

**backup_settings.backup_count_min**

Minimum number of backups to keep. If for example the server is powered off and
then back on a month later, all existing backups would be very old. However,
in that case it is usually not desirable to immediately delete all old backups.
This setting allows specifying a minimum number of backups that should always
be preserved regardless of their age.

**backup_hour**

The hour of day at which to take new full backup. If backup interval is less
than 24 hours this is used as base for calculating the backup times. E.g. if
backup interval was 6 hours and backup hour was 4, backups would be taken at
hours 4, 10, 16 and 22.

**backup_minute**
The minute of hour at which to take new full backup.

**backup_interval_minutes**

The interval in minutes at which to take new backups. Individual binary logs
are backed up as soon as they're created so there's usually no need to have
very frequent full backups.
Note: If this value is not does not have a factor of 1440 (1 day) then the backup_hour and backup_minute
settings cannot be changed once the first backup has been taken, as having a cycle not as a multiple of days
means that the hour and minute of the backup will not be the same each day.

**forced_binlog_rotation_interval**

How frequently, in seconds, to force creation of new binary log if one hasn't
been created otherwise. This setting ensures that environments with low rate of
changes so that new binary logs are not created because the size limit is
exceeded also get all data backed up frequently enough.

**scheduled_backups_enabled**

Boolean setting, defaults to `true`. When set to `false`, MyHoard will not
automatically schedule new backups based on `backup_interval_minutes`,
`backup_hour` and `backup_minute`. Backups can still be triggered manually via
`POST /backup`. This is useful when backup timing should be fully controlled
by an external scheduler rather than MyHoard itself. Note that this only
affects new base backup scheduling; binary log uploads and existing backup
streams continue as usual.

**upload_site**

Name of the backup site to which new backups should be created to. See
`backup_sites` for more information. Only needs to be defined if multiple
non-recovery backup sites are present.

**incremental.enabled**

Boolean setting, which controls periodic incremental backups, according to the schedule
`incremental.full_backup_week_schedule`

**incremental.full_backup_week_schedule**

A string of comma-separated days of the week: `mon`, `tue`, `wed`, `thu`, `fri`, `sat`, `sun`.
Defines on which days full backups should be taken, thus other days incremental backups will be done.
E.g. if the value of this setting is `sun,wed`, then full backup is taken on Sundays and Wednesdays, other days of the
week incremental backups will be scheduled. Requires `"incremental.enabled": true`.

**backup_sites**

Object storage configurations and encryption keys. This is an object with
`"site_name": {<site_config>}` entries. Typically there is only a single
backup site but in cases where new server needs to fetch a backup from a
different location than where it should start writing its own backups there
could be two. The backup site name has no relevance for MyHoard and you can
pick whatever names you like.

Each site has the following configuration options:

**backup_sites.{name}.compression**

The compression method and option to use for binary logs uploaded to this
site:

**backup_sites.{name}.compression.algorithm**

One of the supported compression algorithms: `lzma`, `snappy`, `zstd`.
Defaults to `snappy`.

**backup_sites.{name}.compression.level**

Compression level for `lzma` or `zstd`.

**backup_sites.{name}.encryption_keys**

This is an object containing two keys, `public` and `private`. These define
the RSA master key used for encrypting/decrypting individual encryption keys
used for actual data encryption/decryption. The values must be in PEM format.

**backup_sites.{name}.object_storage**

The object storage configuration for this backup site. Please refer to the
[PGHoard readme](https://github.com/aiven/pghoard) for details regarding these
settings.

**backup_sites.{name}.recovery_only**

This site is not considered for new backups, it can only be used for recovering
an existing backup. Its backups are never used as the base of an incremental
backup, so the first backup after restoring from it is always a full one.

**binlog_purge_settings.enabled**

If `true` MyHoard purges binary logs that are no longer required. The
recommended configuration is to have MySQL keep binary logs around for a
longish period of time (several days) but have this setting enabled so that
MyHoard removes the binary logs as soon as they aren't needed anymore.

Note that in order to consider replication to other MySQL servers that are
part of the cluster the `PUT /replication_state` API must be used to
periodically tell MyHoard what transactions other cluster nodes have applied
to avoid MyHoard purging binary logs that haven't been replicated. This state
update is not strictly required since MySQL will not allow purging binary logs
that connected standbys don't yet have but in case standbys get temporarily
disconnected relevant binlogs could get purged. Also, in case a standby is
promoted as new master it should still have any binary log that any other
standby hasn't yet received so that when the other standbys start to replicate
from the standby that gets promoted as master they are able to get in sync.
This requires MyHoard on the standby to know what transactions other standbys
have applied.

**binlog_purge_settings.min_binlog_age_before_purge**

Minimum age of a binary log before purging it is considered. It is advisable to
set this to some minutes to avoid any race conditions where e.g. new standby
joins the cluster but MyHoard hasn't yet been informed of its replication
position and could end up purging binary log that the new standby could end up
needing.

**binlog_purge_settings.purge_interval**

Number of seconds between checks for binary logs that could be removed.

**binlog_purge_settings.max_files_per_cycle**

Maximum number of binary log files to purge in a single purge cycle. When a large
backlog of binary logs becomes eligible for purging at once (for example after
lowering `min_binlog_age_before_purge`), purging them all in one
`PURGE BINARY LOGS` statement makes MySQL hold `LOCK_index` for the entire
operation, which stalls all committing transactions until it completes. Bounding
the number of files per cycle breaks a large backlog into many small purges, each
holding the lock only briefly. When a cycle is capped and more safely-purgeable
binary logs remain, the next chunk runs on the following control-loop tick without
waiting for `purge_interval`, so a large backlog drains one chunk per tick instead
of one chunk per interval. The oldest eligible files are always purged first. Set
to `null` to disable the file-count limit.

**binlog_purge_settings.max_bytes_per_cycle**

Maximum total size, in bytes, of binary log files to purge in a single purge
cycle. This works together with `max_files_per_cycle`; whichever limit is reached
first bounds the cycle. At least one file is always purged even if it alone
exceeds this limit, so purging always makes forward progress. Set to `null` to
disable the byte-size limit.

**binlog_purge_settings.purge_when_observe_no_streams**

Allow purging binary logs when no active backups exist. This setting is mostly
relevant for detached read-only replicas that are not configured to take
backups of their own. In this case the read replica would see no active backups
because the backup site used by the source service has been specified as
recovery only site for the replica. For any other nodes than detached read-only
replicas this setting can be set to `false`, for the replicas this should be
`true` or else MyHoard cannot do any purging at all.

**http_address**

The IP address to which MyHoard binds its HTTP server. It is highly recommended
to use local loopback address. MyHoard provides no authentication or TLS
support for the HTTP requests and they should only be made from localhost
unless you use something like HAProxy to add authentication and encryption.

**http_port**

The TCP port to which MyHoard binds its HTTP server.

**mysql.binlog_prefix**

The full path and file name prefix of binary logs. This must be the same as the
corresponding MySQL configuration option except full path is always required
here.

**mysql.client_params**

The parameters MyHoard uses to connect to MySQL. Because MyHoard needs to
perform certain low level operations like manually patch GTID executed value in
`mysql.gtid_executed` table while restoring data the user account must have
high level of privileges.

**mysql.config_file_name**

Full path of the MySQL server configuration file. This is passed to Percona
XtraBackup while creating or restoring full database snapshot.

**mysql.data_directory**

Full path of the MySQL data directory. This is currently only used for getting
file sizes for reporting and progress tracking purposes.

**mysql.relay_log_index_file**

Full path of the MySQL relay log index file. This must be the same as the
corresponding MySQL configuration option except full path is always required
here.

**mysql.relay_log_prefix**

The full path and file name prefix of relay logs. This must be the same as the
corresponding MySQL configuration option except full path is always required
here.

**recovery_window_audit_interval**

Interval in seconds between automatic point-in-time recovery window audits,
see `GET /status/pitr`. Each audit lists all remote binary log and metadata
objects, so choose an interval that suits the amount of retained history, e.g.
`3600`. Defaults to `null`, which disables automatic audits; an audit then only
runs when `GET /status/pitr` is called.

**restore_auto_mark_backups_broken**

Boolean value. Enables a mechanism to automatically mark backups as broken if restoration fails for
multiple times in a row. Defaults to `false`

**restore_download_workers_count**

Number of worker processes downloading binlogs during a restore,
defaults to `max(cpu_count - 1, 1)`

**restore_free_memory_percentage**

Maximum percentage of system memory to allow xtrabackup to use while
preparing a basebackup for restoration. If not defined, use xtrabackup's
default value.

**restore_use_memory**

This option affects how much memory is allocated and is similar to
innodb_buffer_pool_size. This option is only relevant in the --prepare phase.
The default value is 100MB. The recommended value is between 1GB to 2GB.
THe size is specified in bytes.
When use_memory and free_memory_percentage are both set, free_memory_percentage will be ignored.

**restore_max_binlog_bytes**

Maximum amount of disk space to use for binary logs including pre-fetched logs
that are not yet being applied and the binary logs that MySQL is currently
applying. When Percona XtraBackup is restoring the full database snapshot
MyHoard starts prefetching binary logs that are needed on top of the full
snapshot. Up to this number of bytes are fetched. When the snapshot has been
restored MyHoard tells MySQL to start applying the binary logs it has managed
to pre-fetch thus far and keep on pre-fetching files as long as the total size
of pre-fetched and files being applied is below the limit (files are deleted as
soon as they have been fully applied).

This should be set to something like 1% of all disk space or at least a few
hundred MiBs (depending on individual binary log max size] so that sufficient
number of binary logs can be fetched.

**sentry_dsn**

Set this value to Sentry Data Source Name (DSN) string to have any unexpected
exceptions sent to Sentry.

**server_id**

Server identifier of this node (integer in the range 1 - 0x7FFFFFFF). This must
match the corresponding MySQL configuration option for this node.

**start_command**

Command used for starting MySQL. This is mostly used for tests. In any
production setups using systemd to manage MySQL server daemon is highly
recommended.

**state_directory**

Directory where to store MyHoard state files. MyHoard stores its full state
into a number of separate JSON files.

**statsd**

Statsd configuration used for sending metrics data points. The implementation
will send tags along the data points so Telegraf Statsd or other similar
implementation that can handle the tags is expected.

The tags specified here are also reused for Sentry.

**systemctl_command**

The `systemctl` base command to invoke when MyHoard needs to start or stop
the MySQL server. This is only used when restoring a backup where MySQL needs
to be started after full database snapshot has been recovered and restarted
a couple of times with slightly different settings to allow patching GTID
executed information appropriately.

**systemd_env_update_command**

A command to invoke before `systemctl` to configure MySQL server to use the
desired configuration options. This is typically just the built-in
`myhoard_mysql_env_update` command that writes to MySQL systemd environment
file. Separate command is needed to allow running the update as root user.

**systemd_service**

Name of the MySQL systemd service.

**temporary_directory**

Temporary directory to use for backup and restore operations. This is currently
not used directly by MyHoard but instead passed on to Percona XtraBackup. It is
recommended not to use `/tmp` for this because that is an in-memory file
system on many distributions and the exact space requirements for this
directory are not well defined.

**xtrabackup.copy_threads**

Number of worker threads created by XtraBackup for parallel copying data files when taking a backup. The default value is ``1``.

Note: It is recommended to use more threads for copying than to compress or encrypt.

**xtrabackup.compress_threads**

Number of worker threads created by XtraBackup for parallel compression when taking a backup. The default value is ``1``.

**xtrabackup.encrypt_threads**

Number of worker threads created by XtraBackup for parallel encryption when taking a backup. The default value is ``1``.

**xtrabackup.lock_ddl**

How XtraBackup should lock DDL while taking a basebackup, either ``ON`` or
``REDUCED``. When not set (the default) ``--lock-ddl`` is not passed at all and
XtraBackup's own default applies, which is ``ON`` at the time of writing. An
explicit value is always passed through, so it does not depend on XtraBackup's
default. For a value MyHoard does not recognise a warning is logged and
``--lock-ddl`` is not passed, so XtraBackup's default applies.

With ``ON`` the DDL lock is taken before the data files are copied and held
until the copy finishes, so the lock lasts as long as the backup and grows with
the size of the data.

With ``REDUCED`` the InnoDB data is copied without the lock, DDL is tracked
through the redo log, and a short lock is taken at the end of the backup only to
reconcile the tables that DDL touched. That keeps the lock window roughly
constant regardless of how much data there is. ``REDUCED`` requires Percona
XtraBackup 8.4 or newer (and therefore MySQL 8.4 or newer). On older versions a
warning is logged and ``--lock-ddl`` is not passed, so XtraBackup's default
applies. It works for both full and incremental backups but cannot be combined
with XtraBackup's page tracking, which MyHoard does not use.

**xtrabackup.register_redo_log_consumer**

Lets XtraBackup register as a redo log consumer at the start of the backup.
The server does not remove a redo log that Percona XtraBackup (the consumer) has not yet copied.
The consumer reads the redo log and manually advances the log sequence number (LSN).
The server blocks the writes during the process. Based on the redo log consumption,
the server determines when it can purge the log. It is disabled by default.

**xtrabackup.throttle**

Limits how fast XtraBackup copies data files when taking a backup, to lower the
IO pressure on the server. The value is the number of 10 MB chunks read per
second, so ``1`` is roughly 10 MB/s and ``10`` roughly 100 MB/s. When not set
(the default) or ``0``, ``--throttle`` is not passed and the backup runs as fast
as the disk allows. For a value that is not a non-negative integer a warning is
logged and ``--throttle`` is not passed.

Every data file read counts as one chunk even when the file is much smaller than
10 MB, so on a server with many small tables the number of files slows the
backup down as much as the size of the data does. At ``1`` even a nearly empty
server takes about a minute to back up.

For full backups both reads and writes are limited, for incremental backups only
reads. An incremental backup still reads every page of every tablespace to find
the ones that changed, so its read IO is about the size of the whole dataset and
this is what the throttle limits.

The limit is shared by all ``copy_threads``, so both can be set together; more
threads do not raise the throughput past the throttle. The redo log is copied
without a limit. If the data copy is slowed down too much on a write-heavy
server the redo log can wrap around before the backup is done, which fails the
backup. Enabling ``register_redo_log_consumer`` or increasing
``innodb_redo_log_capacity`` protects against that.

# HTTP API

MyHoard provides an HTTP API for managing the service. The various entry points
are described here.

All APIs return a response like this on error:

```
{
  "message": "details regarding what went wrong"
}
```

## GET /backup

Lists all available backups. This call takes no request parameters. Response
format is as follows:

```
{
  "backups": [
    {
      "basebackup_info": {
        ...
      },
      "closed_at": "2019-05-23T06:29:10.041489Z",
      "completed_at": "2019-05-22T06:29:20.582302Z",
      "recovery_site": false,
      "recovery_window": {
        "start": 1558506560.582302,
        "end": 1558592942
      },
      "resumable": true,
      "site": "{backup_site_name}",
      "stream_id": "{backup_identifier}"
    }
  ],
  "recovery_window_checked_at": 1558593000.123456
}
```

In case MyHoard has not yet finished fetching the list of backups the root
level `"backups"` value will be `null`.

**recovery_window_checked_at**

Unix timestamp of the recovery window audit that the `recovery_window` values
come from, or `null` if no audit has run yet. Listing backups never runs an
audit; see `recovery_window_audit_interval` and `GET /status/pitr`. Check this
value for staleness: if an audit fails, the previous result is kept.

**basebackup_info**

This contains various details regarding the full snapshot that is the basis of
this backup.

**closed_at**

The time at which last binary log to this stream was uploaded and no more
uploads are expected. The backup can resume to any point in time between
`closed_at` and `completed_at`. If `closed_at` is `null` the backup is
active and new binary logs are still being uploaded to it.

**recovery_site**

Tells whether the backup site this backup is stored into is recovery only.

**recovery_window**

The verified point-in-time recovery interval of this backup from the latest
audit, as Unix timestamps in UTC: a `PUT /status` restore of this
`stream_id` can reach any `target_time` between `start` and `end`. `start` is the
basebackup `end_ts` and `end` is the last binary log transaction timestamp
reached before any gap. `null` when no audit has run, when the backup was
created after the latest audit, or when the audit found no usable coverage for
it (incomplete, broken or otherwise excluded backup, no binary logs, or a gap
immediately after the basebackup). See `GET /status/pitr` for gap details.

**resumable**

Tells whether the backup is in a state that another server can continue backing
up data to it. When current master server starts a new backup it first needs to
upload the initial full snapshot and some associated metadata. Before that is
done no other server could possibly do anything useful with that backup. Once
these steps are completed then if the master fails for any reason and one of
the standbys are promoted as new master the newly promoted master can continue
uploading binary logs to the existing active backup. If the backup is not
resumable the new master needs to discard it and start new backup from scratch.

**site**

Name of the backup site this backup is stored into.

**stream_id**

Identifier of this backup.

## POST /backup

Create new full backup or force binary log rotation and back up the latest
binary log file. Request body must be like this:

```
{
  "backup_type": "{basebackup|binlog}",
  "wait_for_upload": 3.0,
  "incremental": false
}
```

**backup_type**

This specifies the kind of backup to perform. If set to `basebackup` a new
full backup is created and old backup is closed once that is complete. If set
to `binlog` this rotates currently active binary log so that a finished
binary log file with all current transactions is created and that file is then
backed up.

**wait_for_upload**

This is only valid in case `backup_type` is `binlog`. In that case the
operation will block for up to as many seconds as specified by this parameter
for the binary log upload to complete before returning.

**incremental**

Boolean value, when `true` - requests incremental base backup if possible.
Setting is used only in combination with `basebackup` backup_type.
Defaults to `false`.

Response on success looks like this:

```
{
  "success": true
}
```

When `backup_type` is `binlog` the response also carries the local index of
the binary log file that was completed by the rotation and is now queued for
upload:

```
{
  "success": true,
  "binlog_index": 123
}
```

`binlog_index` is the file completed by the rotation. It is `null` only if
MySQL lists fewer than two binary logs after the rotation, which does not
happen in normal operation. The upload itself happens in the background.
Callers that need to know when it landed should compare `binlog_index`
against `latest_uploaded_binlog_index` from `GET /status` instead of relying
on `wait_for_upload`, which holds the request open and says nothing about the
outcome; `success` is `true` whether or not the upload completed in time.

## PATCH /backup/settings

This endpoint is used to update backup settings

```
{
  "paused_until": "{isodatetime|null}",
  "allow_incremental_only": {true|false}
}
```

### Allowed parameters are:

**paused_until** (isodatetime | null) - The date after which backups are resumed (should be in iso-format), when null is specified the backups are resumed

**allow_incremental_only** (boolean, optional, defaults to `false`) - While the backups are paused, still run the
scheduled incremental backups, only if they are possible. Scheduled full backups stay skipped, and a scheduled
incremental backup that turns out to be impossible (no usable base backup, broken backup, xtrabackup version change) is
skipped or dropped instead of falling back to a full backup, so only binary logs are uploaded. Incremental backups are
never taken unless `incremental.enabled` is set, and then only as scheduled by `incremental.full_backup_week_schedule`.
Requesting it while `incremental.enabled` is not set is rejected with a 400, as it would only be a plain pause.
It can only be given together with a `paused_until` date and belongs to that pause only: it is stored in the state
file, so it survives a restart, each pause request replaces it and resuming the backups resets it. Backups requested
manually via `POST /backup` ignore the pause: such a request also replaces a scheduled request of the same time that
is waiting because of the pause.

A scheduled backup request that was queued before the pause, or while it is active, is never dropped. It is kept as it
is, and shows in `backup_request` of `GET /status`, until the pause ends, when it starts as usual. During the pause it
only starts when it is an incremental backup that is possible, and `allow_incremental_only` is set; otherwise it waits,
and is looked at again once per hour.

### Response

```
{
  "success": true
}
```

## PATCH /binlogs

This endpoint manages binlogs

```
{
  "binlog_index": "{int}",
}
```

### Allowed parameters are:

**binlog_index** (int) - Is used to update the binlog index, is used when for some reason binlogs are missing

### Response

```
{
  "success": true
}
```

## PATCH /backup/{stream_id}

This endpoint updates settings of a single, already completed backup.

```
{
  "broken": "{bool}",
  "expire_after_seconds": "{number}",
}
```

**stream_id**

Identifier of the backup to update.

### Allowed parameters are:

**broken** (bool) - Marks the backup as broken (`true`) or clears a previous broken
mark (`false`). A broken backup is skipped when picking a backup to restore from. The
request is queued and applied asynchronously by the controller.

**expire_after_seconds** (number, optional) - Number of seconds to wait for the
`broken` change to be applied before responding. Without this parameter the endpoint
returns as soon as the request has been queued, without waiting for it to be applied.
If the change has not been applied within the given time, or applying it failed, the
endpoint responds with an error.

### Response

```
{
  "success": true
}
```

## PUT /backup/{stream_id}/preserve

Create a request for updating the preservation status of a backup. Request body must be like this:

```
{
  "preserve_until": "2023-09-01T00:00:0000",
  "wait_for_applied_preservation": 3.0,
}
```

**stream_id**

Identifier of this backup.

**preserve_until**

Optional datetime value in ISO format for keeping the backup from being deleted.
If a valid value is provided, the backup will be preserved until the specified datetime.
If not provided or has a null value, the backup can be deleted due to old age.

**wait_for_applied_preservation**

Optional amount of time to the wait for the preservation request to be effectively executed. The
operation will block for up to as many seconds as specified by this parameter.


Response on success looks like this:

```
{
  "success": true
}
```


## PUT /replication_state

This call can be used to inform MyHoard of the executed GTIDs on other servers
in the cluster to allow MyHoard to only purge binlogs that have been fully
applied on all cluster nodes. Request body must be like this:

```
{
  "server1": {
    "206375d9-ec5a-46b7-bb26-b621812e7471": [[1, 100]],
    "131a1f4d-fb7a-44fe-94b9-5508445aa126": [[1, 5858]],
  },
  "server2": {
    "206375d9-ec5a-46b7-bb26-b621812e7471": [[1, 100]],
    "131a1f4d-fb7a-44fe-94b9-5508445aa126": [[1, 5710]],
  }
}
```

The main level object must have an entry for each server in the cluster. The
names of the servers are not relevant as long as they are used consistently.
For each of the servers the value is an object that contains server UUID as the
key and list of GNO start end ranges as the value. The server UUID is the
original server from which the transactions originated, not the UUID of the
server reporting the numbers. In the example both servers `server1` and
`server2` have executed transactions 206375d9-ec5a-46b7-bb26-b621812e7471:1-100
and both have executed some part of transactions from server
131a1f4d-fb7a-44fe-94b9-5508445aa126 but `server1` is further ahead, having
executed GNOs up until 5858 while `server2` is only at 5710.

Note that it is not expected to have multiple masters active at the same time.
Multiple server UUIDs exist when old master servers have been replaced.

Response on success echoes back the same data sent in the request.

## GET /status

Returns current main mode of MyHoard, the binary log upload position and the
state of base backups that have been requested or started but are not yet
listed as completed. Response looks like this:

```
{
  "mode": "{active|idle|observe|promote|restore}",
  "latest_uploaded_binlog_index": 123,
  "paused_backups_until": "{isodatetime|null}",
  "paused_allow_incremental_only": false,
  "backup_request": {
    "backup_reason": "{requested|scheduled}",
    "incremental_requested": false,
    "normalized_backup_time": "2026-10-26T03:00:00+00:00"
  },
  "backups_in_progress": [
    {
      "backup_reason": "{requested|scheduled}",
      "created_at": 1792998000.123,
      "incremental": false,
      "normalized_backup_time": "2026-10-26T03:00:00+00:00",
      "phase": "{basebackup|binlog_catchup|binlog}",
      "stream_id": "2026-10-26T10:00:00.123456+00:00_…"
    }
  ]
}
```

**paused_backups_until** is the date until which scheduled backups are paused, `null` when they are not. It is
kept after it has passed, only the comparison with the current time tells whether the pause is still active.
**paused_allow_incremental_only** tells whether scheduled incremental backups still run during that pause.

See the status update API for more information regarding the different modes.

**latest_uploaded_binlog_index** is the highest local binary log index that
every completed backup stream, one in the regular binary log phase, has
uploaded. Every binary log at or below it is in object storage for every
currently active completed stream. Closed historical streams are not part of
the value; they ended before these binary logs and can only be restored to a
point in time within their own lifetime. This is deliberately a weaker rule
than `wait_for_upload` uses. That wait also counts a stream still catching up
after a new base backup; here such a stream is not counted, because it is not
a restore candidate until it completes, and it completes only once it has
caught up with the previous stream. So the value is not held back by the new
stream's catch-up position during a base backup replacement, while
`wait_for_upload` may still report the same index as pending during that
window.

The value is `null` when no stream is in the regular binary log phase
(`idle`, `observe` or `restore` mode, or before the first base backup has
completed) and while such a stream has not uploaded its first file yet. Note
that a stream inherited through promotion skips, rather than uploads, binary
logs that carry no new GTIDs until its first real upload, and a skipped file
does not move this value. On an idle server after a failover the value can
therefore stay `null` until the next base backup. Treat `null` as "not
confirmed", never as "nothing to back up". Poll it after `POST /backup` with
`backup_type` `binlog` to learn when the returned `binlog_index` has landed.

**backup_request** is the base backup request that MyHoard has accepted, from
`POST /backup` or its own backup schedule, but has not started a backup for
yet. It is `null` when there is none. MyHoard keeps a single request, so a new
one either replaces the pending one or is folded into it. A node in `observe` mode keeps
the request too and takes the backup if it is promoted.

**backups_in_progress** lists the base backups this node is taking or finishing
that are not yet listed as completed in `GET /backup`, oldest first. `phase` is
`basebackup` while the base backup is being taken and uploaded,
`binlog_catchup` while the new backup uploads the binary logs written since,
and `binlog` for the moment between completion and the backup list refresh.
`created_at` is when MyHoard started the backup for a request, so the
completed backup's `basebackup_info.start_ts` is at or after it. Only `active`
mode nodes take base backups, so the list is empty in other modes, except
during promotion, when the new primary takes over the old primary's
unfinished backups. It takes over only backups whose base backup is already
uploaded, so these are listed in phase `binlog_catchup` and keep the old
primary's `created_at`. A base backup the old primary was still taking is not
continued.

MyHoard moves a request from `backup_request` to `backups_in_progress`, and a
backup from `backups_in_progress` to the completed backups in `GET /backup`,
without a gap in between. A request that is in neither field and has no
completed backup started at or after it in `GET /backup` is not on its way,
for example because MyHoard was restarted while the base backup was being
taken. Request it again.

Read `GET /status` before `GET /backup`. A backup only moves forward, so one
that completes between the two reads shows up in both, which is harmless. In
the other order it can show up in neither and look lost.

## GET /status/pitr

Audit PITR coverage directly in object storage, separately for each configured
backup site. Returns the latest audit result; when there is none yet or when
called with `?refresh=true` a new audit runs first. Audits also run in the
background every `recovery_window_audit_interval` seconds when configured:

```sh
curl --fail http://localhost:16001/status/pitr
curl --fail 'http://localhost:16001/status/pitr?refresh=true'
```

Example response (timestamps are Unix seconds in UTC):

```json
{
  "checked_at": 1770000120,
  "sites": {
    "default": {
      "window": {
        "start": 1769900000,
        "end": 1770000000,
        "backups": [
          {"stream_id": "older", "start": 1769900000, "end": 1769990000},
          {"stream_id": "newer", "start": 1769980000, "end": 1770000000}
        ]
      },
      "windows": [
        {
          "start": 1769900000,
          "end": 1770000000,
          "backups": [
            {"stream_id": "older", "start": 1769900000, "end": 1769990000},
            {"stream_id": "newer", "start": 1769980000, "end": 1770000000}
          ]
        }
      ],
      "backup_windows": {
        "older": {"start": 1769900000, "end": 1769990000},
        "newer": {"start": 1769980000, "end": 1770000000}
      },
      "latest_binlog_timestamp": 1770000000,
      "time_since_latest_binlog": 120,
      "gaps": [],
      "excluded_backups": [],
      "errors": []
    }
  }
}
```

`window` is the longest continuous coverage ending at the latest observed
uploaded binlog transaction timestamp. Its start is a completed basebackup's
`end_ts`. Overlapping usable backup windows are combined; for a restore, select
a backup from `backups` whose individual interval contains the target time.
This does not mean that the oldest backup alone can restore the whole window.
Incomplete or broken basebackups, missing split files, and incremental backups
without their required base chain cannot provide coverage.

The audit applies primary-promotion rules and checks remote binlog sequence
numbers and GTID continuity from each basebackup. At a gap, coverage from that
backup stops before the missing data. A later usable basebackup can establish
a new window. `gaps` identifies affected streams and missing sequence or GTID
ranges, including gaps outside the current window. `excluded_backups` lists
completed streams with unusable basebackup data or dependencies.

`windows` lists all continuous coverage intervals in chronological order,
including older ones that end at a gap; restoring to a time between two
windows is not possible. `backup_windows` gives the interval of each individual
backup (`null` when it provides no coverage); these are also returned by
`GET /backup`.

`window: null` means no verified continuous coverage reaches the latest observed
binlog, or no basebackup with uploaded binlogs is available. Treat an HTTP error
as an unsuccessful audit, not as an empty or healthy recovery window.

A stream whose metadata cannot be read (for example a missing initial
promotion) is listed in `errors` and skipped, without failing the audit of the
other streams. As such a stream may hide newer binlogs, `window` is `null`
unless every failed stream was closed before the window ends.

Each audit sends the `myhoard.pitr.window_available`, `myhoard.pitr.gaps`,
`myhoard.pitr.errors` and `myhoard.pitr.time_since_latest_binlog` gauges tagged
with `site`; failed background audits increment `myhoard.pitr.audit_errors`.

The upper bound is **not now**: unrotated or unuploaded transactions are not
protected. `time_since_latest_binlog` is the age of the latest observed binlog
transaction, not upload delay; an idle database can have a large value. To
establish a fresh upload checkpoint, use `POST /backup` with
`backup_type: "binlog"` and poll `GET /status` until
`latest_uploaded_binlog_index` covers the returned `binlog_index`, then audit.

Every audit lists remote binlog buckets and metadata, so its cost grows with
retained history. Audits run outside the HTTP event loop and never
concurrently. This is a metadata
audit, not a restore test or payload integrity check, and listings are not an
atomic storage snapshot. Missing first/intermediate binlogs are detected from
sequence numbers. Deleted tail binlogs can also be detected when the running
MyHoard retains their upload records, but a tail never observed by this instance
cannot be distinguished from a stream that stopped uploading. Timestamp bounds
use binlog transaction timestamps and assume consistent source clocks.

## PUT /status

Updates current main mode of MyHoard. Request must be like this:

```
{
  "force": false,
  "mode": "{active|idle|observe|promote|restore}",
  "site": "{site_name}",
  "stream_id": "{backup_id}",
  "target_time": null,
  "target_time_approximate_ok": false
}
```

**force**

This value can only be passed when switching mode to active.

When binary log restoration is ongoing setting this true will cause mode to
be forcibly switched to promote without waiting for all binary logs to get
applied and the promote phase will skip the step of ensuring all binary logs
are applied. If mode is already promote and binary logs are being applied in
that state, the binary logs sync is considered to be immediately complete.
If the server is not currently applying binary logs passing `"force": true`
will cause the operation to fail with error 400.

This parameter is only intended for exceptional situations. For example
broken binary logs that cannot be applied and it is preferable to promote the
server in it's current state. Another possible case is binary logs containing
changes to large tables without primary keys with row format in use and the
operation being so slow that it will not complete in reasonable amount of time.
Data loss will incur when using this option!

**mode**

MyHoard initially starts in mode `idle`. In this state it only fetches the
available backups but doesn't actively do anything else. From `idle` state it
is possible to switch to `restore` or `active` states. Only the very first
server in a new cluster should be switched to `active` state directly from
`idle` state. All other servers must first be switched to `restore` and
only after restoration has finished should other state changes be performed.

When restore operation completes MyHoard automatically transitions to mode
`observe`, in which it keeps track of backups managed by other servers in the
cluster but doesn't actively back up anything. If this node should be the new
master (or new separate forked service) then mode must be switched to
`promote` once MyHoard has changed it from `restore` to `observe`. This
will make MyHoard update metadata in object storage appropriately before
automatically transitioning to state `active`.

Servers in state `active` cannot be transitioned to other states. They are
the active master node and MyHoard on the node must just be deactivated if the
server should stop acting in that role.

**site**

This is only applicable when new mode is `restore`. Identifies the site
containing the backup to restore. Use `GET /backup` to list all available
backups.

**stream_id**

This is only applicable when new mode is `restore`. Identifies the backup
to restore. Use `GET /backup` to list all available backups.

**target_time**

This is only applicable when new mode is `restore`. If this is omitted or
`null` the last available transaction for the given backup is restored. When
this is defined restoration is performed up until the last transaction before
this time. Must be ISO 8601 timestamp. If the requested time is not available
in the given timestamp (time is not between the `completed_at` and
`closed_at` timestamps) the request will fail.

**target_time_approximate_ok**

This is only applicable when new mode is `restore` and `target_time` has
been specified. If this is set to `true` then `target_time` is only used to
restrict results on individual binary log level. That is, the restore process
is guaranteed not to restore binary logs whose first transaction is later than
the given target time but the last file that is picked for restoration is fully
applied even if that means applying some transactions that are more recent than
the target time.

This mode is useful when restoring potentially large number of binary logs and
the exact target time is not relevant. Enabling this mode avoids having to use
the `UNTIL SQL_AFTER_GTIDS = x` parameter for the SQL thread. The `UNTIL`
modifier forces single threaded apply and on multi-core machines makes the
restoration slower. The single threaded mode only applies for the last batch
but that too can be very large and setting this value can significantly reduce
the restoration time.

## GET /status/restore

If current mode is `restore` this API can be used to get details regarding
restore progress. If mode is something else the request will fail with HTTP
status 400. For successful requests the response body looks like this:

```
{
  "basebackup_compressed_bytes_downloaded": 8489392354,
  "basebackup_compressed_bytes_total": 37458729461,
  "basebackup_prepare_progress": null,
  "binlogs_being_restored": 0,
  "binlogs_pending": 73,
  "binlogs_restored": 0,
  "current_backup_incremental": true,
  "current_backup_name": "{backup_identifier}",
  "phase": "{current_phase}",
  "restore_chain_index": 2,
  "restore_chain_total": 3
}
```

**basebackup_compressed_bytes_downloaded**

Number of compressed bytes of the full snapshot that have been downloaded so
far. Decryption and decompression is performed on the fly so these bytes have
also been processed.

**basebackup_compressed_bytes_total**

Total number of (compressed) bytes in the full snapshot.

**basebackup_prepare_progress**

Progress of the current `xtrabackup --prepare` call as an integer
percentage in the range 0..100, or `null` when the coordinator is
outside `preparing_backup` or no scan line has been observed yet. The
value is derived from the InnoDB "Doing recovery: scanned up to log
sequence number N" lines and the `last_lsn` bound recorded in the
backup's checkpoints file. On incremental restores this field tracks
the current prepare iteration only and resets between required backups.

**binlogs_being_restored**

Number of binary logs currently passed on to MySQL to restore.

**binlogs_pending**

Binary logs that are pending to be restored. Note that this number may be
going up if there is currently an active master node that is uploading new
binary logs to the backup being restored and there is no recovery target time
given.

**binlogs_restored**

Number of binary logs that have been successfully applied.

**current_backup_incremental**

Tells whether the backup currently being restored is an incremental backup.
This is `false` while the full snapshot at the start of the restore chain is
being restored.

**current_backup_name**

`stream_id` of the backup currently being restored. When the backup being
restored is incremental, its prerequisite backups (the full backup and any
earlier incremental backups) are restored first, so this differs from the
`stream_id` given in the restore request until the last step of the chain.

**phase**

Current phase of backup restoration. Possible options are these:

- getting_backup_info: Backup metadata is being fetched to determine what
  exactly needs to be restored.
- initiating_binlog_downloads: Binary log prefetch operations are being
  scheduled so that progress with those can be made while the full snapshot is
  being restored.
- restoring_basebackup: The full snapshot is being downloaded and
  extracted (decompressed and decrypted via `xbstream`).
- preparing_backup: `xtrabackup --prepare` is applying the redo/undo
  logs captured in the basebackup, followed by a short `--move-back`.
  On multi-TB restores the prepare step can take hours;
  `basebackup_prepare_progress` reports LSN-derived progress while
  `--prepare` is running and pins at 100 during `--move-back`.
- rebuilding_tables: Rebuilding tables before restoring binary logs. This can
  avoid data corruption when updating from older MySQL versions.
- refreshing_binlogs: Refreshing binary log info to see if new binary logs have
  been uploaded to object storage from current master. This and the other
  binlog related phases are typically entered multiple times as the binlogs are
  handled in batches.
- applying_binlogs: Refreshing the list of binary logs MySQL should be
  restoring.
- waiting_for_apply_to_finish: Waiting for MySQL to finish applying current
  subset of binary logs.
- finalizing: Performing final steps to complete backup restoration.
- completed: The operation has completed. This is typically not returned via
  the API because MyHoard will automatically switch to `observe` mode when
  restoration completes and the restoration status is not available in that
  mode.
- failed: Restoring the backup failed. The operation will be retried
  automatically, but it may fail repeatedly and analyzing logs to get more
  details regarding the failure is advisable.
- failed_basebackup: Terminal state for a RestoreCoordinator instance but
  restoring an earlier backup may be an option.

**restore_chain_index**

1-based position of the backup currently being restored within the restore
chain. For a plain non-incremental restore this is always `1`.

**restore_chain_total**

Total number of backups in the restore chain: the prerequisite backups (the
full backup and any earlier incremental backups) followed by the requested
backup itself. For a plain non-incremental restore this is `1`. The chain is
determined while backup metadata is being fetched, so during the
`getting_backup_info` phase these fields report `1` of `1`.

# Metrics

The following metrics are exported by myhoard:

**myhoard.backup_stream.basebackup_bytes_uploaded**
**myhoard.backup_stream.basebackup_requested**
**myhoard.backup_stream.basebackup_upload_rate**
**myhoard.backup_stream.binlog_upload_rate**
**myhoard.backup_stream.errors**
**myhoard.basebackup.bytes_compressed**
**myhoard.basebackup.bytes_uncompressed**
**myhoard.basebackup.compression_ratio**
**myhoard.basebackup.errors**
**myhoard.basebackup.estimated_progress**
**myhoard.basebackup.optimize_table**
**myhoard.basebackup.xtrabackup_backup**
**myhoard.basebackup_broken**
**myhoard.basebackup_restore.xbstream_extract**
**myhoard.basebackup_restore.xtrabackup_move**
**myhoard.basebackup_restore.xtrabackup_prepare**
**myhoard.binlog.count**
**myhoard.binlog.count_new**
**myhoard.binlog.purged_per_cycle.bytes**
**myhoard.binlog.purged_per_cycle.files**
**myhoard.binlog.remote_copy**
**myhoard.binlog.removed**
**myhoard.binlog.size**
**myhoard.binlog.size_new**
**myhoard.binlog.upload**
**myhoard.binlog.upload_errors**
**myhoard.disk_full_errors**
**myhoard.generic_errors**
**myhoard.http.{name}**
**myhoard.network_errors**
**myhoard.pending_binlog_bytes_max**
**myhoard.pending_binlog_bytes_min**
**myhoard.pending_binlog_count_max**
**myhoard.pending_binlog_count_min**
**myhoard.ratetracker.errors**
**myhoard.remote_read_errors**
**myhoard.remote_write_errors**
**myhoard.restore.basebackup_bytes_downloaded**
**myhoard.restore.binlogs_restored**
**myhoard.restore.cannot_reset**
**myhoard.restore.change_replication_source_to_failed**
**myhoard.restore.download_worker_forced_stop**
**myhoard.restore.pending_binlogs**
**myhoard.restore.unexpected_extra_relay_log**
**myhoard.restore_errors**

# Running container-based tests

Make sure docker is installed (podman currently untested) and just run:

```
make PYTHON_VERSION=3.11 PERCONA_VERSION=8.0.30-23-1.bullseye MYSQL_VERSION=8.0.30 build-setup-specific-image

make dockertest
```

If you don't need to change percona or mysql or python version, but you want to change myhoard source code and re-test,
run:

```
make dockertest-resync
```

to re-sync the source code from the host and re-run the tests.

Take a look at `.github/workflows/build.yaml` for possible version values.

In order to locally launch a single test (again while resyncing from current source code), you can use `pytest-quick` e.g.

```
make PYTEST_ARGS="-k test_3_node_service_failover_and_restore" dockertest-pytest
```

# Running tests natively

Running native tests must NOT be performed as root (requires additional options for mysql)

# Test environment setup: Debian/Ubuntu

Run:

```bash
MYSQL_VERSION=8.0.30
PERCONA_VERSION=8.0.30-23-1.bullseye
make build-dep-ubuntu
make clean
scripts/remove-default-mysql
scripts/install-mysql-packages ${MYSQL_VERSION}
scripts/setup-percona-repo
scripts/install-percona-package ${PERCONA_VERSION}
scripts/install-python-deps
pip3 install -e .
```

Note that since Percona-xtrabackup does not work with a version of MySQL newer
than Percona-xtrabackup, the version strings should match.

This command will install all the required package version. Please note: the state of your environment
WILL change with this command. Both native and Python packages will be installed.

# Test environment setup: Fedora

run:

`make build-dep-fedora`

(this can install or change packages on your host system)

# Running tests

Once the environment setup is over, you can execute

`make PYTHON_VERSION=3.11 coverage`

And have all test run, or just

`python${PYTHON_VERSION} -m pytest "$@"`

Setting `PYTHON_VERSION` is optional, but make sure you're using the same interpreter that was employed during setup, otherwise
you may encounter runtime errors.

# License

MyHoard is licensed under the Apache License, Version 2.0. Full license text
is available in the ``LICENSE`` file and at
http://www.apache.org/licenses/LICENSE-2.0.txt

# Contact

Bug reports and patches are very welcome, please post them as GitHub issues
and pull requests at https://github.com/aiven/myhoard. Any possible
vulnerabilities or other serious issues should be reported directly to the
maintainers <opensource@aiven.io>.

# Trademarks

MySQL is a registered trademark of Oracle and/or its affiliates. Other names may be trademarks of their respective owners.

Telegraf® is a trademark [registered / owned] by InfluxData, which is not affiliated with, and does not endorse, this product.

Percona Xtrabackup is a trademark and property of its respective owners. All product and service names used in this website are for identification purposes only and do not imply endorsement.

# Credits

MyHoard was created by, and is maintained by, [Aiven](https://aiven.io) cloud
data hub developers.

Recent contributors are listed on the GitHub project page,
https://github.com/aiven/myhoard/graphs/contributors

MyHoard uses [Percona Xtrabackup](https://www.percona.com) for creating and
restoring database snapshot excluding binary logs.

Copyright ⓒ 2019 Aiven Ltd.
```
