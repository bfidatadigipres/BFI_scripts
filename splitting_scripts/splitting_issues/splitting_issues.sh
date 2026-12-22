#!/bin/bash -x

# Function to check for control json restrictions
function control {
    boole=$(cat "${LOG_PATH}downtime_control.json" | grep "split_control_delete" | awk -F': ' '{print $2}')
    if [ "$boole" = false, ] ; then
      log "Control json requests script exit immediately"
      exit 0
    fi
}

#Create date variable with today's date in ISO format
printf -v date '%(%Y-%m-%d)T' -1
control

# Remove previous versions of the logs in Isilon and QNAP, to create fresh version
#rm /mnt/isilon/video_operations/processing/log/split.log
rm ${QNAP_01}/processing/log/split.log
rm ${QNAP_08}/processing/log/split.log
rm ${QNAP_08}/memnon_processing/log/split.log

#Video QNAP
cat ${QNAP_01}/processing/log/split_1.log >> "${LOG_PATH}splitting_issues.log"
cat ${QNAP_01}/processing/log/split_2.log >> "${LOG_PATH}splitting_issues.log"
cat ${QNAP_01}/processing/log/split_3.log >> "${LOG_PATH}splitting_issues.log"
cat ${QNAP_01}/processing/log/split_4.log >> "${LOG_PATH}splitting_issues.log"
cat ${QNAP_01}/processing/log/split_5.log >> "${LOG_PATH}splitting_issues.log"
cat ${QNAP_01}/processing/log/split_6.log >> "${LOG_PATH}splitting_issues.log"
cat ${QNAP_01}/processing/log/split_7.log >> "${LOG_PATH}splitting_issues.log"
#Video QNAP-08
cat ${QNAP_08}/processing/log/split_1.log >> "${LOG_PATH}splitting_issues.log"
cat ${QNAP_08}/processing/log/split_2.log >> "${LOG_PATH}splitting_issues.log"
cat ${QNAP_08}/processing/log/split_3.log >> "${LOG_PATH}splitting_issues.log"
cat ${QNAP_08}/processing/log/split_4.log >> "${LOG_PATH}splitting_issues.log"
cat ${QNAP_08}/processing/log/split_5.log >> "${LOG_PATH}splitting_issues.log"
cat ${QNAP_08}/processing/log/split_6.log >> "${LOG_PATH}splitting_issues.log"
cat ${QNAP_08}/processing/log/split_7.log >> "${LOG_PATH}splitting_issues.log"
#Video QNAP-08 Memnon
cat ${QNAP_08}/memnon_processing/log/split_1.log >> "${LOG_PATH}splitting_issues.log"
cat ${QNAP_08}/memnon_processing/log/split_2.log >> "${LOG_PATH}splitting_issues.log"
cat ${QNAP_08}/memnon_processing/log/split_3.log >> "${LOG_PATH}splitting_issues.log"
cat ${QNAP_08}/memnon_processing/log/split_4.log >> "${LOG_PATH}splitting_issues.log"
cat ${QNAP_08}/memnon_processing/log/split_5.log >> "${LOG_PATH}splitting_issues.log"

#Extract all issues that are about timings metadata, and append to single split.log for Steph's team / Michael to fix timings data
#Video QNAP-08
cat ${QNAP_08}/processing/log/split_1.log | grep -v 'already\|Failed\|local variable\|Unable to move\|INFO\|Carrier has no documented\|list index out of range' >> ${QNAP_08}/processing/log/split.log
cat ${QNAP_08}/processing/log/split_2.log | grep -v 'already\|Failed\|local variable\|Unable to move\|INFO\|Carrier has no documented\|list index out of range' >> ${QNAP_08}/processing/log/split.log
cat ${QNAP_08}/processing/log/split_3.log | grep -v 'already\|Failed\|local variable\|Unable to move\|INFO\|Carrier has no documented\|list index out of range' >> ${QNAP_08}/processing/log/split.log
cat ${QNAP_08}/processing/log/split_4.log | grep -v 'already\|Failed\|local variable\|Unable to move\|INFO\|Carrier has no documented\|list index out of range' >> ${QNAP_08}/processing/log/split.log
cat ${QNAP_08}/processing/log/split_5.log | grep -v 'already\|Failed\|local variable\|Unable to move\|INFO\|Carrier has no documented\|list index out of range' >> ${QNAP_08}/processing/log/split.log
cat ${QNAP_08}/processing/log/split_6.log | grep -v 'already\|Failed\|local variable\|Unable to move\|INFO\|Carrier has no documented\|list index out of range' >> ${QNAP_08}/processing/log/split.log
cat ${QNAP_08}/processing/log/split_7.log | grep -v 'already\|Failed\|local variable\|Unable to move\|INFO\|Carrier has no documented\|list index out of range' >> ${QNAP_08}/processing/log/split.log
#Video QNAP-08 Memnon
cat ${QNAP_08}/memnon_processing/log/split_1.log | grep -v 'already\|Failed\|local variable\|Unable to move\|INFO\|Carrier has no documented\|list index out of range' >> ${QNAP_08}/memnon_processing/log/split.log
cat ${QNAP_08}/memnon_processing/log/split_2.log | grep -v 'already\|Failed\|local variable\|Unable to move\|INFO\|Carrier has no documented\|list index out of range' >> ${QNAP_08}/memnon_processing/log/split.>
cat ${QNAP_08}/memnon_processing/log/split_3.log | grep -v 'already\|Failed\|local variable\|Unable to move\|INFO\|Carrier has no documented\|list index out of range' >> ${QNAP_08}/memnon_processing/log/split.>
cat ${QNAP_08}/memnon_processing/log/split_4.log | grep -v 'already\|Failed\|local variable\|Unable to move\|INFO\|Carrier has no documented\|list index out of range' >> ${QNAP_08}/memnon_processing/log/split.>
cat ${QNAP_08}/memnon_processing/log/split_5.log | grep -v 'already\|Failed\|local variable\|Unable to move\|INFO\|Carrier has no documented\|list index out of range' >> ${QNAP_08}/memnon_processing/log/split.
#Video QNAP VIDEO
cat ${QNAP_01}/processing/log/split_1.log | grep -v 'already\|Failed\|local variable\|Unable to move\|INFO\|Carrier has no documented\|list index out of range' >> ${QNAP_01}/processing/log/split.log
cat ${QNAP_01}/processing/log/split_2.log | grep -v 'already\|Failed\|local variable\|Unable to move\|INFO\|Carrier has no documented\|list index out of range' >> ${QNAP_01}/processing/log/split.log
cat ${QNAP_01}/processing/log/split_3.log | grep -v 'already\|Failed\|local variable\|Unable to move\|INFO\|Carrier has no documented\|list index out of range' >> ${QNAP_01}/processing/log/split.log
cat ${QNAP_01}/processing/log/split_4.log | grep -v 'already\|Failed\|local variable\|Unable to move\|INFO\|Carrier has no documented\|list index out of range' >> ${QNAP_01}/processing/log/split.log
cat ${QNAP_01}/processing/log/split_5.log | grep -v 'already\|Failed\|local variable\|Unable to move\|INFO\|Carrier has no documented\|list index out of range' >> ${QNAP_01}/processing/log/split.log
cat ${QNAP_01}/processing/log/split_6.log | grep -v 'already\|Failed\|local variable\|Unable to move\|INFO\|Carrier has no documented\|list index out of range' >> ${QNAP_01}/processing/log/split.log
cat ${QNAP_01}/processing/log/split_7.log | grep -v 'already\|Failed\|local variable\|Unable to move\|INFO\|Carrier has no documented\|list index out of range' >> ${QNAP_01}/processing/log/split.log
