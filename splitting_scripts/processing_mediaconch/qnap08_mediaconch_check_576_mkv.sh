#!/bin/bash

#append today's date to the mediaconch check.txt file
printf -v date '%(%Y-%m-%d %H:%M:%S)T\n' -1

echo === MATROSKA 576 MEDIACONCH POLICY CHECK ---------------------------------------------------------------------------- $date  > ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_check_576_mkv.txt

#For every matroska in the specified folder, test with the matroska mediaconch policy, and append (>>) the result to the mediaconch check mkv.txt file
for f in $(find ${QNAP_08}/processing/mediaconch/failures -maxdepth 1 -name '*.mkv');
do mediaconch --force -p ${QNAP_08}/processing/mediaconch/policies/videoops_mediaconch_policy_mkv_576.xml $f >> ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_check_576_mkv.txt;

done

printf -v date '%(%Y-%m-%d %H:%M:%S)T\n' -1

echo === MATROSKA 576 MEDIACONCH POLICY CHECK COMPLETE ------------------------------------------------------------------- $date  >> ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_check_576_mkv.txt
