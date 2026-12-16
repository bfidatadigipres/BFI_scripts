#!/bin/bash

#overwrite today's date to the mediaconch check.txt file
printf -v date '%(%Y-%m-%d %H:%M:%S)T\n' -1

echo === MATROSKA 608 MEDIACONCH POLICY CHECK ---------------------------------------------------------------------------- $date  > ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_check_608_mkv.txt

#For every matroska in the specified folder, test with the matroska 608 mediaconch policy, and append (>>) the result to the mediaconch check mkv.txt file
for f in $(find ${QNAP_08}/processing/mediaconch/validate -maxdepth 1 -name '*.mkv');
do mediaconch --force -p ${QNAP_08}/processing/mediaconch/policies/videoops_mediaconch_policy_mkv_608.xml $f >> ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_check_608_mkv.txt;

done

#append today's date to the mediaconch check.txt file
printf -v date '%(%Y-%m-%d %H:%M:%S)T\n' -1

echo === MATROSKA 608 MEDIACONCH POLICY CHECK COMPLETE ------------------------------------------------------------------- $date  >> ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_check_608_mkv.txt
