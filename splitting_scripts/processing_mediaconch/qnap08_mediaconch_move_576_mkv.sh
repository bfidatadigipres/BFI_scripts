#!/bin/bash

#append today's date to the mediaconch move.txt file
printf -v date '%(%Y-%m-%d %H:%M:%S)T\n' -1
echo === MEDIACONCH MOVE 576 ------------------------------------------------------------- $date   >> ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_move_mkv.txt

cat ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_check_576_mkv.txt | grep pass! | sed 's:.*/::' | parallel "echo Moving {} from failures to source folder >> ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_move_mkv.txt"
cat ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_check_576_mkv.txt | grep pass! | sed 's:.*/::' | parallel "mv ${QNAP_08}/processing/mediaconch/failures/{} ${QNAP_08}/processing/source/{}"

printf -v date '%(%Y-%m-%d %H:%M:%S)T\n' -1
echo === MEDIACONCH MOVE 576 COMPLETE -----------------------------------------------------$date   >> ${QNAP_08}/processing/mediaconch/qnap08_mediaconch_move_mkv.txt
