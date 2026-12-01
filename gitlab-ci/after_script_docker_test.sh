#!/bin/bash -ve

./eos-docker/scripts/collect_logs.sh eos-logs-${CI_JOB_ID}/
# shellcheck source=gitlab-ci/utilities_func_for_tests.sh
source ./gitlab-ci/utilities_func_for_tests.sh --type docker
collect_instance_test_logs eos-mgm1 eos-logs-${CI_JOB_ID}/
./eos-docker/scripts/shutdown_services.sh

# remove unused docker resources -> be it on the runner itself, here shutdown_services.sh should be enough
#docker system prune --all --filter until=30m --force # @note will exploit flag when docker is updated
#docker system prune --force # remove unused docker resources
