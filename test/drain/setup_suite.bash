load ../bats/eos

setup_suite() {
  eos_setup_suite
  make_testdir
  wait_writable "$testdir"
}

teardown_suite() {
  eos_teardown_suite
}
