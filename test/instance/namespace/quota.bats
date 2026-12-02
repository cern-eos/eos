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
