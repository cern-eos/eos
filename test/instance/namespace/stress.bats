# bats file_tags=stress
load ../instance

# The counts look only under test/stress: other tests leave files in test/.

@test "xrdstress writes and reads 100 files" {
  runtest "### Chmod      " unix SUCCESS "" eos chmod "777" "/eos/$EOS_TEST_INSTANCE/test/"
  runtest "### Attr Set   " unix SUCCESS "" eos attr set default=replica "/eos/$EOS_TEST_INSTANCE/test"
  runtest "### Stress Wpp " unix SUCCESS "" stress "-d root://localhost//eos/$EOS_TEST_INSTANCE/test -o wr -f 50 -s 1KB -n stress -j 10 -c -p"
  runtest "### Stress Wp  " unix SUCCESS "" stress "-d root://localhost//eos/$EOS_TEST_INSTANCE/test -o wr -f 50 -s 1KB -n stress -j 10 -c "
  runtest "### Find       " unix SUCCESS "" eosj find "-f --count /eos/$EOS_TEST_INSTANCE/test/stress/ | jq -e '.nfiles == 1000'"
  runtest "### Stress Rp  " unix SUCCESS "" stress "-d root://localhost//eos/$EOS_TEST_INSTANCE/test -o rd -f 50 -s 1KB -n stress -j 10 -c"
  runtest "### Stress Rpp " unix SUCCESS "" stress "-d root://localhost//eos/$EOS_TEST_INSTANCE/test -o rd -f 50 -s 1KB -n stress -j 10 -c -p"
  runtest "### Cleanup    " unix IGNORE  "" eos rm "-r" "/eos/$EOS_TEST_INSTANCE/test/stress/*"
  runtest "### Ls         " unix SUCCESS "" eosj ls "/eos/$EOS_TEST_INSTANCE/test | jq -e '.ls | length == 2'"
  runtest "### Ls         " unix SUCCESS "" eosj ls -l "/eos/$EOS_TEST_INSTANCE/test | jq -e '[.ls[] | select(.mode / 4096 | floor == 4)] | length == 2'"
  runtest "### Ls         " unix SUCCESS "" eosj ls -la "/eos/$EOS_TEST_INSTANCE/test | jq -e '[.ls[] | select(.mode / 4096 | floor == 4)] | length == 4'"
  runtest "### Find       " unix SUCCESS "" eosj find -d "/eos/$EOS_TEST_INSTANCE/test/stress/ | jq -e 'length == 1'"
}
