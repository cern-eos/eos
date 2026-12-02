# bats file_tags=tapejwt
load ../instance

@test "WLCG Tape REST API with tokens" {
  run eos-tape-rest-token-test -h "${EOS_TEST_FULL_REDIRECTOR}" -p "${EOS_HTTPS_PORT}" -t "/eos/$EOS_TEST_INSTANCE/test/instancetest"
  printf '%s\n' "$output"
  # The last line is the PASS, SKIP or FAIL summary.
  [[ ${lines[-1]} != SKIP:* ]] || skip "${lines[-1]#SKIP: }"
  [ "$status" -eq 0 ]
}
