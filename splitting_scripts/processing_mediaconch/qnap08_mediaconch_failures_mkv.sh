#!/bin/bash

#overwrite today's date to the mediaconch failures.txt file
printf -v date '%(%Y-%m-%d %H:%M:%S)T\n' -1
echo MEDIACONCH 608 POLICY CHECK FAILURES FOLDER ------------------------------------------------------------- $date  > ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_failures_mkv.txt

#for every mkv in the specified folders, test with the 608 mkv mediaconch policy, and append (>>) the result to the mediaconch failures.txt file
for f in $(find ${QNAP_08}/processing/mediaconch/failures -maxdepth 1 -name '*.mkv'); do mediaconch --force -p ${QNAP_08}/processing/mediaconch/policies/videoops_mediaconch_policy_mkv_608.xml $f >> ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_failures_mkv.txt ;

done

printf -v date '%(%Y-%m-%d %H:%M:%S)T\n' -1
echo MEDIACONCH 608 POLICY CHECK FAILURES FOLDER COMPLETE -----------------------------------------------------$date  >> ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_failures_mkv.txt

#append today's date to the mediaconch failures.txt file
printf -v date '%(%Y-%m-%d %H:%M:%S)T\n' -1
echo MEDIACONCH 576 POLICY CHECK FAILURES FOLDER ------------------------------------------------------------- $date  >> ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_failures_mkv.txt

#for every mkv in the specified folders, test with the 576 mkv mediaconch policy, and append (>>) the result to the mediaconch failures.txt file
for f in $(find ${QNAP_08}/processing/mediaconch/failures -maxdepth 1 -name '*.mkv'); do mediaconch --force -p ${QNAP_08}/processing/mediaconch/policies/videoops_mediaconch_policy_mkv_576.xml $f >> ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_failures_mkv.txt ;

done

printf -v date '%(%Y-%m-%d %H:%M:%S)T\n' -1
echo MEDIACONCH 576 POLICY CHECK FAILURES FOLDER COMPLETE -----------------------------------------------------$date  >> ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_failures_mkv.txt
