#!/bin/bash -x

cd ${QNAP_01}/Public/F47/processing/segmented
echo "Checking for empty folders in qnap_video..."
find . -type d -mtime +1 -empty -print | grep .
if [[ $? == 0 ]]
then
  echo "Empty folders found in qnap_video, running rmdir command with Parallel"
  find . -type d -mtime +1 -empty -print | sudo parallel rmdir {}
else
  echo "No empty folders found in qnap_video, moving on..."
fi

cd ${QNAP_H22}/processing/segmented
echo "Checking for empty folders in qnap_h22..."
find . -type d -mtime +1 -empty -print | grep .
if [[ $? == 0 ]]
then
  echo "Empty folders found in qnap_h22, running rmdir command with Parallel"
  find . -type d -mtime +1 -empty -print | sudo parallel rmdir {}
else
  echo "No empty folders found in qnap_h22, moving on..."
fi

cd ${QNAP_08}/processing/segmented
echo "Checking for empty folders in qnap_08..."
find . -type d -mtime +1 -empty -print | grep .
if [[ $? == 0 ]]
then
  echo "Empty folders found in qnap_08, running rmdir command with Parallel"
  find . -type d -mtime +1 -empty -print | sudo parallel rmdir {}
else
  echo "No empty folders found in qnap_08, script exiting."
fi

cd ${QNAP_08}/memnon_processing/segmented
echo "Checking for empty folders in qnap_08 memnon_processing..."
find . -type d -mtime +1 -empty -print | grep .
if [[ $? == 0 ]]
then
  echo "Empty folders found in qnap_08, running rmdir command with Parallel"
  find . -type d -mtime +1 -empty -print | sudo parallel rmdir {}
else
  echo "No empty folders found in qnap_08, script exiting."
fi

cd ${QNAP_10}/processing/segmented
echo "Checking for empty folders in qnap_10..."
find . -type d -mtime +1 -empty -print | grep .
if [[ $? == 0 ]]
then
  echo "Empty folders found in qnap_10, running rmdir command with Parallel"
  find . -type d -mtime +1 -empty -print | sudo parallel rmdir {}
else
  echo "No empty folders found in qnap_10, moving on..."
fi
