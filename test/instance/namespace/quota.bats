# bats file_tags=quota
load ../instance

# A quota node of its own: other tests leave files of nobody and adm in test/.
QUOTA_DIR=/eos/$EOS_TEST_INSTANCE/test/quota

@test "user and project quota" {
  [ "$(space_value default quota)" = on ] || skip "the quota of the default space is off"
  # if quota is enabled
  runtest "### Chmod     " unix SUCCESS "" eos chmod "777" "/eos/$EOS_TEST_INSTANCE/test/instancetest"
  runtest "### Mkdir     " unix SUCCESS "" eos mkdir -p $QUOTA_DIR
  runtest "### Chmod     " unix SUCCESS "" eos chmod 777 $QUOTA_DIR
  runtest "### Quota     " unix SUCCESS "" eos quota set -u ${NOBODY_UID} -p $QUOTA_DIR -v 1T -i 1
  runtest "### Upload    " unix SUCCESS "" upload "/etc/passwd" "$QUOTA_DIR/passwd.quota" "-ODeos.ruid=${NOBODY_UID}" "-DITransactionTimeout 30"
  runtest "### Quota     " unix SUCCESS "" eos quota set -u ${NOBODY_UID} -p $QUOTA_DIR -v 1T -i 1M
  runtest "### Upload    " unix SUCCESS "" upload "/etc/passwd" "$QUOTA_DIR/passwd.quota" "-ODeos.ruid=${NOBODY_UID}" "-DITransactionTimeout 30"
  runtest "### Rem       " unix IGNORE  "" eos rm    "$QUOTA_DIR/passwd.quota"
  runtest "### Quota     " unix SUCCESS "" eos quota set -u ${NOBODY_UID} -p $QUOTA_DIR -v 1T -i 1M
  runtest "### Quota     " unix ERROR "" eos quota set -u ${NOBODY_UID} -p /doesnotexist -v 1T -i 1M
  runtest "### Quota     " unix SUCCESS "" eos quota set -u 3 -p $QUOTA_DIR -v 1T -i 1M
  runtest "### Upload    " unix SUCCESS "" upload "$TESTSYSFILE1K" "$QUOTA_DIR/1k" "-ODeos.ruid=3" "-DITransactionTimeout 30"
  runtest "### QUpdate   " unix SUCCESS "" eos_quota "$QUOTA_DIR/" "uid=adm"
  runtest "### Rem       " unix IGNORE  "" eos rm "$QUOTA_DIR/1k"
  runtest "### Mkdir     " unix SUCCESS "" eos mkdir /eos/$EOS_TEST_INSTANCE/test/testproj
  runtest "### Quota     " unix SUCCESS "" eos quota set -g 99 -p /eos/$EOS_TEST_INSTANCE/test/testproj -v 1T -i 1M
  runtest "### Upload    " unix SUCCESS "" upload "$TESTSYSFILE1K" "/eos/$EOS_TEST_INSTANCE/test/testproj/1k" "-ODeos.ruid=3"
  runtest "### QUpdate   " unix SUCCESS "" eosj quota ls "/eos/$EOS_TEST_INSTANCE/test/testproj" "| jq -e 'any(.result[]; .gid == \"project\" and .space == \"/eos/$EOS_TEST_INSTANCE/test/testproj/\")'"
  runtest "### Rem       " unix IGNORE  "" eos rm  "/eos/$EOS_TEST_INSTANCE/test/testproj/1k"
  runtest "### RmdQuota  " unix SUCCESS "" eos quota rmnode -p "/eos/$EOS_TEST_INSTANCE/test/testproj/"
  runtest "### QUpdate   " unix ERROR   "" eos_quota_node_exists "/eos/$EOS_TEST_INSTANCE/test/testproj/"
  runtest "### Rmdir     " unix SUCCESS "" eos rmdir "/eos/$EOS_TEST_INSTANCE/test/testproj/"
  runtest "### RmdQuota  " unix SUCCESS "" eos quota rmnode -p "$QUOTA_DIR/"
  runtest "### Rmdir     " unix SUCCESS "" eos rmdir "$QUOTA_DIR/"
}

# The files of nobody to move, outside of the quota node $1/dst: in the quota
# node of test/
QUOTA_MV_DIR=/eos/$EOS_TEST_INSTANCE/test/quota-mv
NOBODY_CGI="-ODeos.ruid=${NOBODY_UID}\&eos.rgid=${NOBODY_GID}"

quota_mv_setup() {
  local d=$QUOTA_MV_DIR
  runtest "### Mkdir     " unix SUCCESS "" eos mkdir -p $d/src/dir
  runtest "### Mkdir     " unix SUCCESS "" eos mkdir -p $d/dst
  runtest "### Chmod     " unix SUCCESS "" eos chmod -r 777 $d
  runtest "### Upload    " unix SUCCESS "" upload "$TESTSYSFILE1K" "$d/src/file" "$NOBODY_CGI"
  runtest "### Upload    " unix SUCCESS "" upload "$TESTSYSFILE1K" "$d/src/dir/file" "$NOBODY_CGI"
}

# The quota of nobody in $QUOTA_MV_DIR/dst is exceeded: a write is refused,
# and moving files in must be refused as well
quota_mv_check() {
  local d=$QUOTA_MV_DIR
  local nobody="EOSROLE='-r ${NOBODY_UID} ${NOBODY_GID}'"
  runtest "### Upload    " unix ERROR   "" upload "$TESTSYSFILE1K" "$d/dst/1k.over" "$NOBODY_CGI"
  runtest "### Mv        " unix ERROR   "$nobody" eos mv $d/src/file $d/dst/file
  runtest "### Mv        " unix ERROR   "$nobody" eos mv $d/src/dir $d/dst/dir
  runtest "### Ls        " unix ERROR   "" eos stat $d/dst/file
  runtest "### Ls        " unix ERROR   "" eos stat $d/dst/dir
  runtest "### RmdQuota  " unix IGNORE  "" eos quota rmnode -p "$d/dst/"
  runtest "### Cleanup   " unix IGNORE  "" eos rm -r $d
}

@test "rename into a quota node over its inode limit is refused" {
  [ "$(space_value default quota)" = on ] || skip "the quota of the default space is off"
  quota_mv_setup
  local dst=$QUOTA_MV_DIR/dst
  # Two files of nobody, then an inode limit of one below them
  runtest "### Quota     " unix SUCCESS "" eos quota set -u ${NOBODY_UID} -p $dst -v 1T -i 2
  runtest "### Upload    " unix SUCCESS "" upload "$TESTSYSFILE1K" "$dst/1k.1" "$NOBODY_CGI"
  runtest "### Upload    " unix SUCCESS "" upload "$TESTSYSFILE1K" "$dst/1k.2" "$NOBODY_CGI"
  runtest "### Quota     " unix SUCCESS "" eos quota set -u ${NOBODY_UID} -p $dst -v 1T -i 1
  runtest "### Quota     " unix SUCCESS "" eosj quota ls -u ${NOBODY_UID} $dst "| jq -e 'any(.result[]; .space == \"$dst/\" and .statusfiles == \"exceeded\")'"
  quota_mv_check
}

@test "rename into a quota node over its volume limit is refused" {
  [ "$(space_value default quota)" = on ] || skip "the quota of the default space is off"
  quota_mv_setup
  local dst=$QUOTA_MV_DIR/dst
  # A volume limit has to be above the FUSE booking size of the MGM
  # (EOS_MGM_FUSE_BOOKING_SIZE, 5 GiB by default)
  if ! eos quota set -u ${NOBODY_UID} -p $dst -v 10M -i 1M; then
    eos quota rmnode -p $dst/ || true
    eos rm -r $QUOTA_MV_DIR || true
    skip "a volume quota of 10 MB needs EOS_MGM_FUSE_BOOKING_SIZE below 10 MB"
  fi
  # About 11 MB of nobody, written under a higher limit: an upload over the
  # limit is refused, so the 10 MB limit alone never gets exceeded. The inode
  # limit is far from reached.
  runtest "### Quota     " unix SUCCESS "" eos quota set -u ${NOBODY_UID} -p $dst -v 1T -i 1M
  for i in $(seq 11); do
    runtest "### Upload    " unix SUCCESS "" upload "$TESTSYSFILE1M" "$dst/1m.$i" "$NOBODY_CGI"
  done
  runtest "### Quota     " unix SUCCESS "" eos quota set -u ${NOBODY_UID} -p $dst -v 10M -i 1M
  runtest "### Quota     " unix SUCCESS "" eosj quota ls -u ${NOBODY_UID} $dst "| jq -e 'any(.result[]; .space == \"$dst/\" and .statusbytes == \"exceeded\" and .statusfiles == \"ok\")'"
  quota_mv_check
}

@test "rename into a quota node with room is allowed" {
  [ "$(space_value default quota)" = on ] || skip "the quota of the default space is off"
  quota_mv_setup
  local d=$QUOTA_MV_DIR
  local nobody="EOSROLE='-r ${NOBODY_UID} ${NOBODY_GID}'"
  runtest "### Quota     " unix SUCCESS "" eos quota set -u ${NOBODY_UID} -p $d/dst -v 1T -i 1M
  runtest "### Mv        " unix SUCCESS "$nobody" eos mv $d/src/file $d/dst/file
  runtest "### Mv        " unix SUCCESS "$nobody" eos mv $d/src/dir $d/dst/dir
  runtest "### Ls        " unix SUCCESS "" eos stat $d/dst/file
  runtest "### Ls        " unix SUCCESS "" eos stat $d/dst/dir/file
  runtest "### RmdQuota  " unix IGNORE  "" eos quota rmnode -p "$d/dst/"
  runtest "### Cleanup   " unix IGNORE  "" eos rm -r $d
}
