#!/bin/sh

testOutput=$1

total=0
possible=0

passTest() {
    inc=$1
    testName=$2
    possible=$((possible + inc))

    if grep -qF -- "--- PASS: $testName " "$testOutput"; then
        total=$((total + inc))
        echo "$testName passed"
    else
        echo "$testName failed"
    fi
}

echo "*** Grading rubric ***"
passTest 1 TestReadWriteFrame/small/ReadFrame
passTest 1 TestReadWriteFrame/small/WriteFrame
passTest 1 TestReadWriteFrame/large/ReadFrame
passTest 1 TestReadWriteFrame/large/WriteFrame
passTest 1 TestReadWriteFrame_Invalid
passTest 1 TestSwitch_Simple/discovery
passTest 1 TestSwitch_Simple/discovery/unicast
passTest 1 TestSwitch_Simple/discovery/unicast/regular
passTest 1 TestSwitch_Simple/discovery/unicast/drop_packets
passTest 1 TestSwitch_Simple/broadcast_frame
passTest 1 TestSwitch_Simple/bad_frame
passTest 1 TestSwitch_Simple
passTest 1 TestSwitch_Error/read_error
passTest 1 TestSwitch_Error/close_error

echo "**********************"
echo "Total: $total points ($possible points possible)"
echo "**********************"
