#!/bin/bash

#append today's date to the mediaconch move.txt file
printf -v date '%(%Y-%m-%d %H:%M:%S)T\n' -1
echo === MEDIACONCH MOVE 608 ------------------------------------------------------------- $date   >> ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_move_mkv.txt

cat ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_check_608_mkv.txt | grep pass! | sed 's:.*/::' | parallel "echo Moving {} from validate to source folder >> ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_move_mkv.txt"
cat ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_check_608_mkv.txt | grep pass! | sed 's:.*/::' | parallel "mv ${QNAP_08}/processing/mediaconch/validate/{} ${QNAP_08}/processing/source/{}"
cat ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_check_608_mkv.txt | grep fail! | sed 's:.*/::' | parallel "echo Moving {} from validate to failures folder >> ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_move_mkv.txt"
cat ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_check_608_mkv.txt | grep fail! | sed 's:.*/::' | parallel "mv ${QNAP_08}/processing/mediaconch/validate/{} ${QNAP_08}/processing/mediaconch/failures/{}"

printf -v date '%(%Y-%m-%d %H:%M:%S)T\n' -1
echo === MEDIACONCH MOVE 608 COMPLETE ------------------------------------------------------------- $date   >> ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_move_mkv.txt
