#!/bin/bash

# Function to check for control json restrictions
function control {
    boole=$(cat "${LOG_PATH}downtime_control.json" | grep "split_control_delete" | awk -F': ' '{print $2}')
    if [ "$boole" = false, ] ; then
      log "Control json requests script exit immediately"
      exit 0
    fi
}
control

# Create full timestamp variable for use in logging below
date=$(date +'%Y-%m-%d')
date_FULL=$(date +'%Y-%m-%d  - %T')

# This script simply archives the central splitting issues log once a day, and creates an empty placeholder for new logs
mv ${LOG_PATH}splitting_issues.log ${LOG_PATH}splitting_issues_archived/${date}_splitting_issues.log
touch ${LOG_PATH}splitting_issues.log
