#!/bin/bash -x

# Create full timestamp variable for use in logging
date_FULL=$(date +'%Y-%m-%d - %T')
log="${LOG_PATH}"

echo "===== Start deletion of Ofcom transcode source MOVs: $(date) ==============" >> "${log}ofcom_delete_post_transcode.log"

# === ISILON VIDEO OPERATIONS block  =======
#find ${ISILON}/video_operations/processing/transcode/original/ -maxdepth 1 -type f | while IFS= read -r files; do
#  filename=$(basename "${files}")
#  filename_clean=$(basename "${files}" .mov)
#  count_transcoded_log=$(cat "${log}f47_transcode.log" | grep 'successful' | grep -c "${filename}")

#  if [ -f "${ISILON}/video_operations/processing/source/1/${filename_clean}.mkv" ] ||
#  [ -f "${ISILON}/video_operations/processing/source/2/${filename_clean}.mkv" ] ||
#  [ -f "${ISILON}/video_operations/processing/source/3/${filename_clean}.mkv" ] ||
#  [ -f "${ISILON}/video_operations/processing/source/4/${filename_clean}.mkv" ] ||
#  [ -f "${ISILON}/video_operations/processing/source/5/${filename_clean}.mkv" ] ||
#  [ -f "${ISILON}/video_operations/processing/source/6/${filename_clean}.mkv" ] ||
#  [ -f "${ISILON}/video_operations/processing/source/7/${filename_clean}.mkv" ] ||
#  [ -f "${ISILON}/video_operations/processing/source/8/${filename_clean}.mkv" ] ||
#  [ -f "${ISILON}/video_operations/processing/source/9/${filename_clean}.mkv" ] ||
#  [ -f "${ISILON}/video_operations/processing/source/10/${filename_clean}.mkv" ]; then
#      count_output=1
#  else
#      count_output=0
#  fi

#  if [[ $count_transcoded_log -gt 0 ]] || [[ $count_output -gt 0 ]]; then
# echo "rm ${ISILON}/video_operations/processing/transcode/original/${filename}" >> "${log}ofcom_mov_audit.txt"
# echo "${date_FULL} INFO ${filename} found in transcode.log or ${filename_clean} found in splitting source folders - deleting file" >> "${log}ofcom_delete_post_transcode.log"
#  else
#    echo "${date_FULL} WARNING Not deletable, not found in transcode logs or splitting source: ${ISILON}/video_operations/processing/transcode/original/${filename}" >> "${log}ofcom_delete_post_transcode.log"
#  fi
#done

# Run Media Info and Media Trace log creation for movs before running deletion
#find ${ISILON}/video_operations/processing/transcode/original/ -maxdepth 1 -name '*.mov' | cut -c 60- | parallel "mediainfo --Details=0 --Output=TXT ${ISILON}/video_operations/processing/backup/delete/{} > ${log}media_trace_source_movs/{}.mediainfo_and_mediatrace.xml"
#find ${ISILON}/video_operations/processing/transcode/original/ -maxdepth 1 -name '*.mov' | cut -c 60- | parallel "mediainfo --Details=1 --Output=TXT ${ISILON}/video_operations/processing/backup/delete/{} >> ${log}media_trace_source_movs/{}.mediainfo_and_mediatrace.xml"
#find ${ISILON}/video_operations/processing/transcode/original/ -maxdepth 1 -name '*.mov' | cut -c 60- | parallel "mediainfo --Details=0 --Output=XML ${ISILON}/video_operations/processing/backup/delete/{} > ${log}media_trace_source_movs/{}.mediainfo_and_mediatrace.xml"
#find ${ISILON}/video_operations/processing/transcode/original/ -maxdepth 1 -name '*.mov' | cut -c 60- | parallel "mediainfo --Details=1 --Output=XML ${ISILON}/video_operations/processing/backup/delete/{} >> ${log}media_trace_source_movs/{}.mediainfo_and_mediatrace.xml"

#echo "${date_FULL} INFO MediaTrace reports created for all MOVs in ${ISILON}/video_operations/processing/transcode/original/ folder" >> "${log}ofcom_delete_post_transcode.log"

# Use the audit results to run a deletion of the confirmed MOVs
#parallel --jobs 4 < "${log}ofcom_mov_audit.txt"

#echo "${date_FULL} INFO Deletion completed for all MOVs in ${ISILON}/video_operations/processing/transcode/original/ folder" >> "${log}ofcom_delete_post_transcode.log"

# Clear the audit document for clean slate next runtime
#echo > "${log}ofcom_mov_audit.txt"

# === QNAP VIDEO block  =======
find ${QNAP_01}/Public/F47/processing/transcode/original/ -maxdepth 1 -type f | while IFS= read -r files; do
  filename=$(basename "${files}")
  filename_clean=$(basename "${files}" .mov)
  count_transcoded_log=$(cat "${log}f47_transcode.log" | grep 'successful' | grep -c "${filename}")

  if [ -f "${QNAP_01}/Public/F47/processing/source/1/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/2/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/3/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/4/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/5/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/6/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/7/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/8/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/9/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/10/${filename_clean}.mkv" ]; then
      count_output=1
  else
      count_output=0
  fi

  if [[ $count_transcoded_log -gt 0 ]] || [[ $count_output -gt 0 ]]; then
 echo "rm ${QNAP_01}/Public/F47/processing/transcode/original/${filename}" >> "${log}ofcom_mov_audit.txt"
 echo "${date_FULL} INFO ${filename} found in transcode.log or ${filename_clean} found in splitting source folders - deleting file" >> "${log}ofcom_delete_post_transcode.log"
  else
    echo "${date_FULL} WARNING Not deletable, not found in transcode logs or splitting source: ${QNAP_01}/Public/F47/processing/transcode/original/${filename}" >> "${log}ofcom_delete_post_transcode.log"
  fi
done

# Run Media Info and Media Trace log creation for movs before running deletion
find ${QNAP_01}/Public/F47/processing/transcode/original/ -maxdepth 1 -name '*.mov' | cut -c 58- | parallel "mediainfo --Details=0 --Output=TXT ${QNAP_01}/Public/F47/processing/backup/delete/{} > ${log}media_trace_source_movs/{}.mediainfo_and_mediatrace.xml"
find ${QNAP_01}/Public/F47/processing/transcode/original/ -maxdepth 1 -name '*.mov' | cut -c 58- | parallel "mediainfo --Details=1 --Output=TXT ${QNAP_01}/Public/F47/processing/backup/delete/{} >> ${log}media_trace_source_movs/{}.mediainfo_and_mediatrace.xml"
find ${QNAP_01}/Public/F47/processing/transcode/original/ -maxdepth 1 -name '*.mov' | cut -c 58- | parallel "mediainfo --Details=0 --Output=XML ${QNAP_01}/Public/F47/processing/backup/delete/{} > ${log}media_trace_source_movs/{}.mediainfo_and_mediatrace.xml"
find ${QNAP_01}/Public/F47/processing/transcode/original/ -maxdepth 1 -name '*.mov' | cut -c 58- | parallel "mediainfo --Details=1 --Output=XML ${QNAP_01}/Public/F47/processing/backup/delete/{} >> ${log}media_trace_source_movs/{}.mediainfo_and_mediatrace.xml"

echo "${date_FULL} INFO MediaTrace reports created for all MOVs in ${QNAP_01}/Public/F47/processing/transcode/original/ folder" >> "${log}ofcom_delete_post_transcode.log"

# Use the audit results to run a deletion of the confirmed MOVs
parallel --jobs 4 < "${log}ofcom_mov_audit.txt"

echo "${date_FULL} INFO Deletion completed for all MOVs in ${ISILON}/video_operations/processing/transcode/original/ folder" >> "${log}ofcom_delete_post_transcode.log"

# === QNAP-08 block  =======
find ${QNAP_08}/processing/transcode/original/ -maxdepth 1 -type f | while IFS= read -r files; do
  filename=$(basename "${files}")
  filename_clean=$(basename "${files}" .mov)
  count_transcoded_log=$(cat "${log}f47_transcode.log" | grep 'successful' | grep -c "${filename}")

  if [ -f "${QNAP_01}/Public/F47/processing/source/1/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/2/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/3/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/4/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/5/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/6/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/7/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/8/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/9/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/10/${filename_clean}.mkv" ]; then
      count_output=1
  else
      count_output=0
  fi

  if [[ $count_transcoded_log -gt 0 ]] || [[ $count_output -gt 0 ]]; then
 echo "rm ${QNAP_08}/processing/transcode/original/${filename}" >> "${log}ofcom_mov_audit.txt"
 echo "${date_FULL} INFO ${filename} found in transcode.log or ${filename_clean} found in splitting source folders - deleting file" >> "${log}ofcom_delete_post_transcode.log"
  else
    echo "${date_FULL} WARNING Not deletable, not found in transcode logs or splitting source: ${QNAP_08}/processing/transcode/original/${filename}" >> "${log}ofcom_delete_post_transcode.log"
  fi
done

# Run Media Info and Media Trace log creation for movs before running deletion
find ${QNAP_08}/processing/transcode/original/ -maxdepth 1 -name '*.mov' | cut -c 58- | parallel "mediainfo --Details=0 --Output=TXT ${QNAP_08}/processing/backup/delete/{} > ${log}media_trace_source_movs/{}.mediainfo_and_mediatrace.xml"
find ${QNAP_08}/processing/transcode/original/ -maxdepth 1 -name '*.mov' | cut -c 58- | parallel "mediainfo --Details=1 --Output=TXT ${QNAP_08}/processing/backup/delete/{} >> ${log}media_trace_source_movs/{}.mediainfo_and_mediatrace.xml"
find ${QNAP_08}/processing/transcode/original/ -maxdepth 1 -name '*.mov' | cut -c 58- | parallel "mediainfo --Details=0 --Output=XML ${QNAP_08}/processing/backup/delete/{} > ${log}media_trace_source_movs/{}.mediainfo_and_mediatrace.xml"
find ${QNAP_08}/processing/transcode/original/ -maxdepth 1 -name '*.mov' | cut -c 58- | parallel "mediainfo --Details=1 --Output=XML ${QNAP_08}/processing/backup/delete/{} >> ${log}media_trace_source_movs/{}.mediainfo_and_mediatrace.xml"

echo "${date_FULL} INFO MediaTrace reports created for all MOVs in ${QNAP_08}/processing/transcode/original/ folder" >> "${log}ofcom_delete_post_transcode.log"

# Use the audit results to run a deletion of the confirmed MOVs
parallel --jobs 4 < "${log}ofcom_mov_audit.txt"

echo "${date_FULL} INFO Deletion completed for all MOVs in ${QNAP_08}/processing/transcode/original/ folder" >> "${log}ofcom_delete_post_transcode.log"

# === QNAP-03 block  =======
find "${QNAP_01}/Public/VideoTemp/processing/transcode/original" -maxdepth 1 -type f | while IFS= read -r files; do
  filename=$(basename "${files}")
  filename_clean=$(basename "${files}" .mov)
  count_transcoded_log=$(cat "${log}f47_transcode_2.log" | grep 'successful' | grep -c "${filename}")

  if [ -f "${QNAP_01}/Public/F47/processing/source/1/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/2/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/3/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/4/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/5/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/6/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/7/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/8/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/9/${filename_clean}.mkv" ] ||
  [ -f "${QNAP_01}/Public/F47/processing/source/10/${filename_clean}.mkv" ]; then
      count_output=1
  else
      count_output=0
  fi

  if [[ $count_transcoded_log -gt 0 ]] || [[ $count_output -gt 0 ]]; then
 echo "rm ${QNAP_03}/VideoTemp/processing/transcode/original/${filename}" >> "${log}ofcom_mov_audit.txt"
 echo "${date_FULL} INFO ${filename} found in transcode.log or ${filename_clean} found in splitting source folders - deleting file" >> "${log}ofcom_delete_post_transcode.log"
  else
    echo "${date_FULL} WARNING Not deletable, not found in transcode logs or splitting source: ${QNAP_03}/VideoTemp/processing/transcode/original/${filename}" >> "${log}ofcom_delete_post_transcode.log"
  fi
done

# Run Media Info and Media Trace log creation for movs before running deletion
find ${QNAP_03}/VideoTemp/processing/transcode/original -maxdepth 1 -name '*.mov' | cut -c 63- | parallel "mediainfo --Details=0 --Output=TXT ${QNAP_03}/VideoTemp/processing/backup/delete/{} > ${log}media_trace_source_movs/{}.mediainfo_and_mediatrace.xml"
find ${QNAP_03}/VideoTemp/processing/transcode/original -maxdepth 1 -name '*.mov' | cut -c 63- | parallel "mediainfo --Details=1 --Output=TXT ${QNAP_03}/VideoTemp/processing/backup/delete/{} >> ${log}media_trace_source_movs/{}.mediainfo_and_mediatrace.xml"
find ${QNAP_03}/VideoTemp/processing/transcode/original -maxdepth 1 -name '*.mov' | cut -c 63- | parallel "mediainfo --Details=0 --Output=XML ${QNAP_03}/VideoTemp/processing/delete/{} > ${log}media_trace_source_movs/{}.mediainfo_and_mediatrace.xml"
find ${QNAP_03}/VideoTemp/processing/transcode/original -maxdepth 1 -name '*.mov' | cut -c 63- | parallel "mediainfo --Details=1 --Output=XML ${QNAP_03}/VideoTemp/processing/backup/delete/{} >> ${log}media_trace_source_movs/{}.mediainfo_and_mediatrace.xml"

echo "${date_FULL} INFO MediaTrace reports created for all MOVs in ${QNAP_03}/VideoTemp/processing/transcode/original/ folder" >> "${log}ofcom_delete_post_transcode.log"

# Use the audit results to run a deletion of the confirmed MOVs
parallel --jobs 4 < "${log}ofcom_mov_audit.txt"

echo "${date_FULL} INFO Deletion completed for all MOVs in ${QNAP_03}/VideoTemp/processing/transcode/original/ folder" >> "${log}ofcom_delete_post_transcode.log"

# Clear the audit document for clean slate next runtime
echo > "${log}ofcom_mov_audit.txt"

# Log script end
echo "===== Finished deletion of Ofcom transcode source MOVs: $(date) ==============" >> "${log}ofcom_delete_post_transcode.log"

