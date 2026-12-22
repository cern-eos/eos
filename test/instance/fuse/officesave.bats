# bats file_tags=officesave
# An Office save through eosxd must keep the versions of the document
# (EOS-6759). Office saves in four steps:
#   1. write the new content to a first .tmp file
#   2. rename the document to a second .tmp file, the backup
#   3. rename the first .tmp file to the name of the document
#   4. delete the backup
# While a document is open, its lock file "~$<name>" is next to it.
#
# The file has its own eosxd mounts: $on with the option
# hack-ms-office-file-save, $off without it. No mount is a failure, not a skip.
# The switch fusex.officeversions of the default space is on for each test,
# unless the test sets it.
load ../instance

base=$testdir/officesave
on=/test-officeon
off=/test-officeoff
keytab=/etc/eos/fuse.officesave.keytab
switch=fusex.officeversions

setup_file() {
  export X509_USER_PROXY=/tmp/invalid KRB5CCNAME=/tmp/invalid
  export switch_before fuse_uid fuse_gid
  eos quota rmnode -p $base/ >/dev/null 2>&1 || true
  eos rm -r -F --no-confirmation $base >/dev/null 2>&1 || true
  eos mkdir -p $base
  eos chmod 777 $base
  # With the quota of the space on, eosxd can only write under a quota node.
  # The project quota (gid 99) is for all users.
  eos quota set -g 99 -p $base/ -v 1T -i 1M

  # The recycle bin, for the tests with sys.recycle
  if ! eos recycle config --dump | grep -qx enabled=on; then
    undo eos recycle config --enable off
    eos recycle config --enable on
  fi
  eos -j quota ls -p /eos/$EOS_TEST_INSTANCE/proc/recycle/ >/dev/null 2>&1 || eos recycle config --size 100G

  switch_before=$(space_value default $switch)
  [ -z "$switch_before" ] || undo eos space config default $switch=$switch_before
  office_versions on

  # As in fusex.bats: the eosnobody key of the MGM, if it has one
  grep -s eosnobody "${SERVERKEY:-/dev/null}" > $keytab || true
  chmod 444 $keytab
  # A copy that takes more than 5 s fails in the hack
  office_mount $on '"options": {"hack-ms-office-file-save": 1}, "xrdcl": {"RequestTimeout": 5}'
  office_mount $off '"options": {"hack-ms-office-file-save": 0}'

  # The identity of the mounts: the owner of a file written through one
  echo probe > $off/${base#/eos/}/probe
  wait_until 30 holds $base/probe probe ||
    { echo "no write through eosxd. Without a quota for its user: eos space quota default off"; return 1; }
  fuse_uid=$(md_field $base/probe uid)
  fuse_gid=$(md_field $base/probe gid)
}

teardown_file() {
  umount_fuse $on || true
  umount_fuse $off || true
  rmdir $on $off 2>/dev/null || true
  rm -f /etc/eos/fuse.officeon.conf /etc/eos/fuse.officeoff.conf $keytab
  [ -z "$switch_before" ] || office_versions $switch_before || true
  eos quota rmnode -p $base/ >/dev/null 2>&1 || true
  eos rm -r -F --no-confirmation $base >/dev/null 2>&1 || true
  recycle_purge $base/
}

setup() {
  eos_setup
  office_versions on
}

teardown() {
  [ ! -e $BATS_TEST_TMPDIR/slow ] || fst_simulation none
  instance_teardown
}

# ------------------------------------------------------------------------------
# The instance
# ------------------------------------------------------------------------------
# office_versions on|off: the switch
office_versions() {
  eos space config default $switch=$1
}

# office_mount <dir> <json>: an eosxd mount of /eos with these settings. eosxd
# takes its configuration file from the fsname. With a name in it, the log is
# /var/log/eos/fusex/fuse.<fsname>.log, else the mount point is added.
# XRD_REQUESTTIMEOUT of eos.bash would win over the RequestTimeout of the file.
# The host certificate of the MGM can name only its full host name: with
# localhost, the TLS check of eosxd fails.
office_mount() {
  local name=${1#/test-}
  umount -l $1 2>/dev/null || true
  wait_until 30 none pgrep -f "eosxd.*$1"
  mkdir -p $1
  echo "{\"name\": \"$name\", \"hostport\": \"$EOS_TEST_FULL_REDIRECTOR\", \"remotemountdir\": \"/eos/\",
    \"auth\": {\"krb5\": 0, \"ssskeytab\": \"$keytab\"}, $2}" > /etc/eos/fuse.$name.conf
  env -u XRD_REQUESTTIMEOUT eosxd -ofsname=$name $1 > $logs/eosxd.$name.log 2>&1 3>&-
  wait_until 30 test -d $1/${base#/eos/} || { echo "no eosxd mount at $1"; return 1; }
}

# fst_simulation <value>: error.simulation of all FSTs
fst_simulation() {
  local node
  for node in $(json '.result[].hostport' node ls); do
    [ $1 = none ] || undo eos node config $node error.simulation=none
    eos node config $node error.simulation=$1
  done
}

# opens_are_slow: an open on an FST takes more than 4 s
opens_are_slow() {
  local rc=0
  timeout 4 xrdcp -f -s "$url/$base/probe?eos.ruid=0&eos.rgid=0" - >/dev/null 2>&1 || rc=$?
  [ $rc = 124 ]
}

# The names of the documents have characters that the eval of eos() changes
root_eos() {
  command eos -b -r 0 0 "root://$EOS_TEST_REDIRECTOR" "$@"
}

names_in() {
  command eos -j -b -r 0 0 "root://$EOS_TEST_REDIRECTOR" ls -a "$1" 2>/dev/null | jq -r '.ls[]?.name'
}

exists() {
  root_eos fileinfo "$1" >/dev/null 2>&1
}

gone() {
  ! exists "$1"
}

# content <path>: the content of an EOS file, read from its FST
content() {
  xrdcp -f -s "$url/$1?eos.ruid=0&eos.rgid=0" - 2>/dev/null
}

holds() {
  [ "$(content "$1")" = "$2" ]
}

# ------------------------------------------------------------------------------
# A directory with a document. $d is the EOS path of the directory.
# ------------------------------------------------------------------------------
# new_dir <sys.versioning> [recycle]: a new $d, with its own recycle bin or none
new_dir() {
  ndirs=$((${ndirs:-0} + 1))
  d=$base/$BATS_TEST_NUMBER.$ndirs.$(date +%s)
  eos mkdir $d
  eos chmod 777 $d
  eos attr rm sys.recycle $d >/dev/null 2>&1 || true
  eos attr set sys.versioning=$1 $d
  [ -z "${2-}" ] || eos recycle config --add-bin $d
}

# new_doc <name> <content> ...: upload each content to the document, as the user
# of the mounts. Each upload makes a version of the content before it.
new_doc() {
  local c
  for c in "${@:2}"; do
    printf '%s' "$c" | xrdcp -f -s - "$url/$d/$1?eos.ruid=${doc_uid:-$fuse_uid}&eos.rgid=${doc_gid:-$fuse_gid}"
  done
  has_versions "$1" "${@:2:$#-2}"
}

# versions <document>: the content of each version, sorted, on one line
versions() {
  local v c
  for v in $(names_in "$d/.sys.v#.$1" | grep -vxE '\.{1,2}/?'); do
    c=$(content "$d/.sys.v#.$1/$v") || c=UNREADABLE
    echo "${c:-EMPTY}"
  done | sort | xargs
}

# has_versions <document> <content> ...: it has exactly these versions
has_versions() {
  local got
  got=$(versions "$1")
  [ "$got" = "${*:2}" ] || { echo "versions of $1: '$got', expected '${*:2}'"; return 1; }
}

# has_version <document> <content>: one of its versions has this content
has_version() {
  local got
  got=$(versions "$1")
  [[ " $got " == *" $2 "* ]] || { echo "versions of $1: '$got', no '$2'"; return 1; }
}

tmp_entries() {
  names_in "$d" | grep -E '\.tmp/?$'
}

# saved <document> <content>: the save is done, and left no .tmp file and no
# version folder of one
saved() {
  holds "$d/$1" "$2" || { echo "$1 has '$(content "$d/$1")', expected '$2'"; return 1; }
  none tmp_entries
}

# ------------------------------------------------------------------------------
# Office: <mount> <document> <new content>. The content names the .tmp files.
# ------------------------------------------------------------------------------
in_mount() {
  echo "$1/${d#/eos/}"
}

# office_open <mount> <name in the lock file>
office_open() {
  : > "$(in_mount $1)/~\$$2"
  wait_until 30 exists "$d/~\$$2"
}

write_new() {
  printf '%s' "$3" > "$(in_mount $1)/$3new.tmp"
}

rename_to_backup() {
  mv -f "$(in_mount $1)/$2" "$(in_mount $1)/$3bak.tmp"
}

install_new() {
  mv -f "$(in_mount $1)/$3new.tmp" "$(in_mount $1)/$2"
}

delete_backup() {
  rm -f "$(in_mount $1)/$3bak.tmp"
}

office_save() {
  write_new "$@"
  rename_to_backup "$@"
  install_new "$@"
  delete_backup "$@"
  wait_until 60 saved "$2" "$3"
}

# save_keeps_versions <mount> <document> <name in the lock file>
save_keeps_versions() {
  new_dir 10
  new_doc "$2" v0 v1
  office_open $1 "$3"
  office_save $1 "$2" v2
  wait_until 20 has_versions "$2" v0 v1
}

# hack_copy_failed <errno>: the copy of the hack failed for a document in $d.
# Without it, the test did not test what its name says.
hack_copy_failed() {
  grep -a "copy to version path failed" /var/log/eos/fusex/fuse.officeon.log | grep -aF "$d/" | grep -aw "errno=$1"
}

# hack_copy_ended: the MGM has finished the copies that it started for $d, also
# the ones that eosxd no longer waits for
hack_copy_ended() {
  mgm_log | grep -aF '[tpc]: ' | awk -v dir="$d/" '
    { match($0, /tid=[^ ]+/); tid = substr($0, RSTART, RLENGTH) }
    index($0, dir) { running[tid] = 1; started++; next }
    tid in running { delete running[tid] }
    END { for (tid in running) left++; exit !(started && !left) }'
}

# versions_follow_the_rename <mount> <document> <backup>: a save as before the
# change: the version folder moves with the document to the backup, and goes
# with it
versions_follow_the_rename() {
  local f
  f=$(in_mount $1)
  printf v2 > "$f/new.tmp"
  mv -f "$f/$2" "$f/$3"
  wait_until 20 has_versions "$3" v0
  gone "$d/.sys.v#.$2"
  mv -f "$f/new.tmp" "$f/$2"
  rm -f "$f/$3"
  wait_until 30 gone "$d/$3"
  wait_until 30 holds "$d/$2" v2
  wait_until 30 gone "$d/.sys.v#.$3"
  gone "$d/.sys.v#.$2"
}

in_recycle_bin() {
  [ -n "$(recycle_entries "$1 ")" ]
}

# as_before <name in the lock file, or none> <backup> [<command>]: a save that
# the MGM must not take for an Office save. On each mount, with and without a
# recycle bin. <command> changes $d before the save.
as_before() {
  local m bin
  for m in $on $off; do
    for bin in "" recycle; do
      echo "mount $m, recycle bin: ${bin:-none}"
      new_dir 10 $bin
      new_doc doc.docx v0 v1
      ${3:-true}
      [ "$1" = none ] || office_open $m "$1"
      versions_follow_the_rename $m doc.docx $2
      [ -z "$bin" ] || wait_until 30 in_recycle_bin $d/$2
    done
  done
}

versioning_unset() {
  eos attr rm sys.versioning $d
}

# The names in the version folder of a document that are folders themselves
nested_version_folders() {
  names_in "$d/.sys.v#.$1" | grep -F '.sys.v#.'
}

# lost_excel_rename [recycle]: Excel writes the new content to a random name
# without extension. The rename of the document to its backup is lost.
lost_excel_rename() {
  new_dir 10 ${1-}
  new_doc book.xlsx v0 v1
  office_open $off book.xlsx
  printf v2 > "$(in_mount $off)/Cedd4100"
  mv -f "$(in_mount $off)/Cedd4100" "$(in_mount $off)/book.xlsx"
  wait_until 60 holds $d/book.xlsx v2
  wait_until 20 has_versions book.xlsx v0 v1
}

# interrupted_save: a save of doc.docx that stops after step 2: the document is
# gone, its versions are still there
interrupted_save() {
  new_doc doc.docx v0 v1
  office_open $off doc.docx
  rename_to_backup $off doc.docx v2
  wait_until 30 exists $d/v2bak.tmp
  wait_until 30 gone $d/doc.docx
  has_versions doc.docx v0
}

# draft_replaces_the_document: draft.docx (d1, version d0) has got the name
# doc.docx. Its version is one of doc.docx, not hidden one level below.
draft_replaces_the_document() {
  wait_until 30 holds $d/doc.docx d1
  wait_until 20 has_version doc.docx d0
  none nested_version_folders doc.docx
}

# ------------------------------------------------------------------------------
# The hack is on and its copy fails: the case of the ticket
# ------------------------------------------------------------------------------
@test "hack on, version folder of another user: a save keeps the versions" {
  local doc_uid=3 doc_gid=4
  new_dir 10
  eos chown 3:4 $d
  eos chmod 700 $d
  eos attr set sys.acl=u:$fuse_uid:rwx $d
  new_doc doc.docx v0 v1
  office_open $on doc.docx
  office_save $on doc.docx v2
  wait_until 10 hack_copy_failed 13
  wait_until 20 has_versions doc.docx v0 v1
}

@test "hack on, its copy is slower than the request timeout: a save keeps the versions" {
  new_dir 10
  new_doc doc.docx v0 v1
  office_open $on doc.docx
  # The FSTs get slow only after they have the new content
  write_new $on doc.docx v2
  wait_until 60 holds $d/v2new.tmp v2
  touch $BATS_TEST_TMPDIR/slow
  fst_simulation open_delay_8
  wait_until 60 opens_are_slow
  rename_to_backup $on doc.docx v2
  install_new $on doc.docx v2
  delete_backup $on doc.docx v2
  fst_simulation none
  rm $BATS_TEST_TMPDIR/slow
  wait_until 10 hack_copy_failed 121
  # The late end of the copy must not add a version, nor change one
  wait_until 240 hack_copy_ended
  wait_until 60 saved doc.docx v2
  wait_until 20 has_versions doc.docx v0 v1
}

@test "hack on: each save adds exactly one version" {
  new_dir 10
  new_doc doc.docx v0 v1
  office_open $on doc.docx
  office_save $on doc.docx v2
  wait_until 20 has_versions doc.docx v0 v1
  office_save $on doc.docx v3
  wait_until 20 has_versions doc.docx v0 v1 v2
  office_save $on doc.docx v4
  wait_until 20 has_versions doc.docx v0 v1 v2 v3
}

# ------------------------------------------------------------------------------
# The hack is off: the MGM alone keeps the versions
# ------------------------------------------------------------------------------
@test "hack off: each save adds exactly one version" {
  new_dir 10
  new_doc doc.docx v0 v1
  office_open $off doc.docx
  office_save $off doc.docx v2
  wait_until 20 has_versions doc.docx v0 v1
  office_save $off doc.docx v3
  wait_until 20 has_versions doc.docx v0 v1 v2
  office_save $off doc.docx v4
  wait_until 20 has_versions doc.docx v0 v1 v2 v3
}

@test "hack off, with a recycle bin: each save adds exactly one version" {
  new_dir 10 recycle
  new_doc doc.docx v0 v1
  office_open $off doc.docx
  office_save $off doc.docx v2
  wait_until 20 has_versions doc.docx v0 v1
  office_save $off doc.docx v3
  wait_until 20 has_versions doc.docx v0 v1 v2
}

@test "hack off, sys.versioning=1: the newest version stays" {
  new_dir 1
  new_doc doc.docx v1
  office_open $off doc.docx
  office_save $off doc.docx v2
  wait_until 20 has_version doc.docx v1
  office_save $off doc.docx v3
  wait_until 20 has_version doc.docx v2
}

@test "hack off, lock file without the first character (7 character name)" {
  save_keeps_versions $off rapport.docx apport.docx
}

@test "hack off, lock file without the first two characters" {
  save_keeps_versions $off document.docx cument.docx
}

@test "hack off, lock file without the first two characters, one with an accent" {
  save_keeps_versions $off évaluation.docx aluation.docx
}

@test "hack off, a document with macros (.docm)" {
  save_keeps_versions $off doc.docm doc.docm
}

@test "hack off, the backup is deleted before the new file is in place" {
  new_dir 10
  new_doc doc.docx v0 v1
  office_open $off doc.docx
  write_new $off doc.docx v2
  rename_to_backup $off doc.docx v2
  delete_backup $off doc.docx v2
  wait_until 30 gone $d/v2bak.tmp
  install_new $off doc.docx v2
  wait_until 60 saved doc.docx v2
  wait_until 20 has_versions doc.docx v0 v1
}

@test "hack off, Office gives up and renames the backup back: content and versions stay" {
  new_dir 10
  new_doc doc.docx v0 v1
  office_open $off doc.docx
  rename_to_backup $off doc.docx v2
  mv -f "$(in_mount $off)/v2bak.tmp" "$(in_mount $off)/doc.docx"
  wait_until 60 saved doc.docx v1
  wait_until 20 has_versions doc.docx v0
}

@test "hack off, the backup gets another name: the versions follow it" {
  new_dir 10
  new_doc doc.docx v0 v1
  office_open $off doc.docx
  rename_to_backup $off doc.docx v2
  mv -f "$(in_mount $off)/v2bak.tmp" "$(in_mount $off)/copy.docx"
  wait_until 60 saved copy.docx v1
  wait_until 20 has_versions copy.docx v0
  gone "$d/.sys.v#.doc.docx"
}

# eosxd can lose the rename to the backup at a timeout and tell Office that it
# worked. The new file then replaces the document on the MGM.
@test "hack off, the rename to the backup is lost: the replaced document is a version" {
  new_dir 10
  new_doc doc.docx v0 v1
  office_open $off doc.docx
  write_new $off doc.docx v2
  install_new $off doc.docx v2
  wait_until 60 saved doc.docx v2
  wait_until 20 has_versions doc.docx v0 v1
}

@test "hack off, the rename to the backup is lost, with a recycle bin: the replaced document is a version" {
  new_dir 10 recycle
  new_doc doc.docx v0 v1
  office_open $off doc.docx
  write_new $off doc.docx v2
  install_new $off doc.docx v2
  wait_until 60 saved doc.docx v2
  wait_until 20 has_versions doc.docx v0 v1
}

@test "hack off, Excel, the rename to the backup is lost: the replaced document is a version" {
  lost_excel_rename
}

@test "hack off, Excel, the rename to the backup is lost, with a recycle bin: the replaced document is a version" {
  lost_excel_rename recycle
}

# The copy of the hack is made by hand, with its name <ctime>.<fxid>: eosxd
# timed out, but the MGM finished the copy
@test "hack on, its copy is there and the rename to the backup is lost: one version" {
  local copy
  new_dir 10
  new_doc doc.docx v0 v1
  copy=$(printf '%s.%08x' "$(md_field $d/doc.docx ctime)" "$(md_field $d/doc.docx fid)")
  root_eos file copy -f $d/doc.docx "$d/.sys.v#.doc.docx/$copy"
  wait_until 30 has_versions doc.docx v0 v1
  office_open $on doc.docx
  write_new $on doc.docx v2
  install_new $on doc.docx v2
  wait_until 60 saved doc.docx v2
  wait_until 20 has_versions doc.docx v0 v1
}

@test "hack off, another document gets the name after an interrupted save: its versions follow" {
  new_dir 10
  interrupted_save
  new_doc draft.docx d0 d1
  wait_until 30 test -e "$(in_mount $off)/draft.docx"
  mv -f "$(in_mount $off)/draft.docx" "$(in_mount $off)/doc.docx"
  draft_replaces_the_document
}

@test "hack off, a document of another directory gets the name after an interrupted save: its versions follow" {
  local from
  new_dir 10
  new_doc draft.docx d0 d1
  from=$(in_mount $off)
  wait_until 30 test -e "$from/draft.docx"
  new_dir 10
  interrupted_save
  mv -f "$from/draft.docx" "$(in_mount $off)/doc.docx"
  draft_replaces_the_document
}

@test "hack off, a leftover backup of a deleted document: its delete brings no versions back" {
  local f
  new_dir 10
  new_doc doc.docx v0 v1
  office_open $off doc.docx
  write_new $off doc.docx v2
  rename_to_backup $off doc.docx v2
  install_new $off doc.docx v2
  wait_until 60 holds $d/doc.docx v2
  # Office is gone without step 4. The user deletes everything.
  f=$(in_mount $off)
  rm -f "$f/~\$doc.docx" "$f/doc.docx"
  wait_until 30 gone "$d/~\$doc.docx"
  wait_until 30 gone $d/doc.docx
  wait_until 30 gone "$d/.sys.v#.doc.docx"
  rm -f "$f/v2bak.tmp"
  wait_until 30 gone $d/v2bak.tmp
  gone "$d/.sys.v#.doc.docx"
  rmdir "$f"
  wait_until 30 gone $d
}

# ------------------------------------------------------------------------------
# Not an Office save: one condition is missing, the MGM does as before
# ------------------------------------------------------------------------------
@test "no lock file: the versions follow the rename" {
  as_before none bak.tmp
}

@test "lock file of another document: the versions follow the rename" {
  as_before other.docx bak.tmp
}

@test "the new name is not a .tmp: the versions follow the rename" {
  as_before doc.docx doc.bak
}

@test "no sys.versioning: the versions follow the rename" {
  as_before doc.docx bak.tmp versioning_unset
}

# ------------------------------------------------------------------------------
# The switch
# ------------------------------------------------------------------------------
@test "the switch is off by default" {
  [ "$switch_before" = off ] || { echo "$switch was '$switch_before' before the tests"; return 1; }
}

@test "the switch takes on and off, on the default space only" {
  office_versions off
  is off space_value default $switch
  office_versions on
  is on space_value default $switch
  run office_versions maybe
  assert_failure
  run office_versions 1
  assert_failure
  undo eos space rm officesave
  eos space define officesave 1 1
  run eos space config officesave $switch=off
  assert_failure
  eos space rm officesave
  is on space_value default $switch
}

@test "the switch is in the stored configuration" {
  office_versions on
  eos config dump | grep -F "/space/default#$switch" | grep -qw on
  office_versions off
  eos config dump | grep -F "/space/default#$switch" | grep -qw off
}

@test "the switch works at once, without a new mount" {
  office_versions off
  new_dir 10
  new_doc doc.docx v0 v1
  office_open $off doc.docx
  office_save $off doc.docx v2
  wait_until 20 has_versions doc.docx
  office_versions on
  office_save $off doc.docx v3
  wait_until 20 has_versions doc.docx v2
}

@test "switch off during a save: the save keeps the versions" {
  new_dir 10
  new_doc doc.docx v0 v1
  office_open $off doc.docx
  write_new $off doc.docx v2
  rename_to_backup $off doc.docx v2
  office_versions off
  install_new $off doc.docx v2
  delete_backup $off doc.docx v2
  wait_until 60 saved doc.docx v2
  wait_until 20 has_versions doc.docx v0 v1
}

@test "switch off, hack off: the versions follow the rename" {
  local bin
  office_versions off
  for bin in "" recycle; do
    new_dir 10 $bin
    new_doc doc.docx v0 v1
    office_open $off doc.docx
    versions_follow_the_rename $off doc.docx bak.tmp
  done
}

@test "switch off, hack on: the hack keeps the versions" {
  office_versions off
  save_keeps_versions $on doc.docx doc.docx
}
