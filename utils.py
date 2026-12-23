"""
Consolidate all repeat modules
to one utils.py document

2024
"""

import csv
import hashlib
import json
import logging
import os
import re
import smtplib
import ssl
import subprocess
from datetime import date, datetime, timedelta, timezone
from email import encoders
from email.mime.base import MIMEBase
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Final, Optional
from zoneinfo import ZoneInfo

import ffmpeg
import yaml

# BFI library
import adlib_v3 as adlib

# Global imports
LOG_PATH: Final = os.environ.get("LOG_PATH", "")
CONTROL_JSON: str = os.path.join(LOG_PATH, "downtime_control.json")
STORAGE_JSON: str = os.path.join(LOG_PATH, "storage_control.json")
GLOBAL_LOG: Final = os.path.join(LOG_PATH, "autoingest", "global.log")
SMTP_SERVER = os.environ.get("SMTP_SERVER")
SMTP_PORT = os.environ.get("SMTP_PORT")
EMAIL = os.environ.get("EMAIL_ADDRESS")
PASSWORD = os.environ.get("EMAIL_PASSWORD")
CONTEXT = ssl.create_default_context()

PREFIX: Final = ["N", "C", "PD", "SPD", "PBS", "PBM", "PBL", "SCR", "CA", "GUR"]

ACCEPTED_EXT: Final = [
    "avi",
    "mxf",
    "xml",
    "tar",
    "dpx",
    "wav",
    "mpg",
    "mpeg",
    "mp4",
    "m2ts",
    "mov",
    "mkv",
    "wmv",
    "tif",
    "tiff",
    "jpg",
    "jpeg",
    "ts",
    "m2ts",
    "rtf",
    "ttf",
    "srt",
    "scc",
    "itt",
    "stl",
    "cap",
    "dfxp",
    "dxfp",
    "csv",
    "pdf",
    "txt",
    "vtt",
    "ttml",
    "m4v",
]


# (ext: str) -> Optional[str]:
def accepted_file_type(ext):
    """
    Receive extension and returnc
    matching accepted file_type
    """
    ftype = {
        "avi": "avi",
        "imp": "mxf, xml",
        "tar": "dpx, dcp, dcdm, wav, doc, docx, eml, eps, fdr, fdx, jpeg, jpg, msg, numbers, pages, pdf, png, ppt, pptx, psb, psd, rtf, tif, tiff, txt, xls, xlsx",
        "mxf": "mxf, 50i, imp",
        "mpg": "mpeg-1, mpeg-ps",
        "mpeg": "mpeg-1, mpeg-ps",
        "mp4": "mp4",
        "mov": "mov, prores",
        "mkv": "mkv, dpx, dcdm",
        "wav": "wav",
        "wmv": "wmv",
        "tif": "tif, tiff",
        "tiff": "tif, tiff",
        "jpg": "jpg, jpeg",
        "jpeg": "jpg, jpeg",
        "ts": "mpeg-ts",
        "m2ts": "mpeg-ts",
        "srt": "srt",
        "xml": "xml, imp",
        "scc": "scc",
        "itt": "itt",
        "stl": "stl",
        "rtf": "rtf",
        "ttf": "ttf",
        "vtt": "vtt",
        "cap": "cap",
        "dxfp": "dxfp",
        "dfxp": "dfxp",
        "csv": "csv",
        "pdf": "pdf",
        "txt": "txt",
        "ttml": "ttml",
        "m4v": "m4v",
    }

    ext = ext.lower()
    for key, val in ftype.items():
        if key == ext:
            return val

    return None


def split_title(title_article):
    """
    An exception needs adding for "Die " as German language content
    This list is not comprehensive.
    """
    if title_article.startswith(
        (
            "A ",
            "An ",
            "Am ",
            "Al-",
            "As ",
            "Az ",
            "Bir ",
            "Das ",
            "De ",
            "Dei ",
            "Den ",
            "Der ",
            "Det ",
            "Di ",
            "Dos ",
            "Een ",
            "Eene",
            "Ei ",
            "Ein ",
            "Eine",
            "Eit ",
            "El ",
            "el-",
            "En ",
            "Et ",
            "Ett ",
            "Het ",
            "Il ",
            "Na ",
            "A'",
            "L'",
            "La ",
            "Le ",
            "Les ",
            "Los ",
            "The ",
            "Un ",
            "Une ",
            "Uno ",
            "Y ",
            "Yr ",
        )
    ):
        title_split = title_article.split()
        ttl = title_split[1:]
        title = " ".join(ttl)
        title_art = title_split[0]
        return title, title_art

    return title_article, ""


# (arg: str) -> bool:
def check_control(arg):
    """
    Check control json for downtime requests
    based on passed argument
    if not utils.check_control['arg']:
        sys.exit(message)
    """
    if not isinstance(arg, str):
        arg = str(arg)

    with open(CONTROL_JSON) as control:
        j: dict[str, str] = json.load(control)
        if j[arg]:
            return True
        else:
            return False


# (cid_api: str) -> bool:
def cid_check(cid_api):
    """
    Tests if CID API operational before
    all other operations commence
    if not utils.cid_check[API]:
        sys.exit(message)
    """
    if cid_api is None:
        return False
    try:
        dct = adlib.check(cid_api)
        print(dct)
        if isinstance(dct, dict):
            return True
    except KeyError:
        return False


# (file: str) -> dict[str, str]:
def read_yaml(file):
    """
    Safe open yaml and return as dict
    """
    with open(file) as config_file:
        d = yaml.safe_load(config_file)
        return d


# (csv_path: str) -> Iterator[dict[Any, Any]]:
def read_csv(csv_path):
    """
    Check CSV for evidence that fname already
    downloaded. Extract download date and return
    otherwise return None.
    """
    with open(csv_path, "r") as csvread:
        readme = csv.DictReader(csvread)
        return readme


# (fpath: str) -> str:
def read_extract(fpath):
    """
    For reading metadata text files
    and returning as a block
    """
    with open(fpath, "r") as data:
        readme: str = data.read()

    return readme


# (fname: str) -> bool:
def check_filename(fname):
    """
    Run series of checks against BFI filenames
    check accepted prefixes, and extensions
    """
    if not any(fname.startswith(px) for px in PREFIX):
        return False
    if not re.search("^[A-Za-z0-9_.]*$", fname):
        return False

    sname: list[str] = fname.split("_")
    if len(sname) > 4 or len(sname) < 3:
        return False
    if len(sname) == 4 and len(sname[2]) != 1:
        return False

    if "." in fname:
        if len(fname.split(".")) != 2:
            return False
        ext = fname.split(".")[-1]
        if ext.lower() not in ACCEPTED_EXT:
            return False

    return True


# (fname: str) -> tuple[Optional[int], Optional[int]]:
def check_part_whole(fname):
    """
    Check part whole well formed
    """
    match: Optional[re.Match[str]] = re.search(r"(?:_)(\d{2,4}of\d{2,4})(?:\.)", fname)
    if not match:
        print("* Part-whole has illegal charcters...")
        return None, None
    part, whole = [int(i) for i in match.group(1).split("of")]
    len_check = fname.split("_")[-1].split(".")[0]
    # len_check = len_check[-1].split('.')[0]
    str_part, str_whole = len_check.split("of")
    if len(str_part) != len(str_whole):
        return None, None
    if part > whole:
        print("* Part is larger than whole...")
        return None, None
    return part, whole


# (fname: str) -> str | bool | None:
def get_object_number(fname):
    """
    Extract object number from name formatted
    with partWhole, eg N_123456_01of03.ext
    """

    if not any(fname.startswith(px) for px in PREFIX):
        return False

    try:
        splits: list[str] = fname.split("_")
        object_number: Optional[str] = "-".join(splits[:-1])
    except Exception:
        object_number = None
    return object_number


# (ext: str) -> Optional[str]:
def sort_ext(ext):
    """
    Decide on file type
    """
    mime_type = {
        "video": [
            "mxf",
            "mkv",
            "mov",
            "wmv",
            "mp4",
            "mpg",
            "avi",
            "ts",
            "mpeg",
            "m2ts",
            "m4v",
        ],
        "image": ["png", "gif", "jpeg", "jpg", "tif", "pct", "tiff"],
        "audio": ["wav", "flac", "mp3"],
        "document": [
            "docx",
            "pdf",
            "vtt",
            "doc",
            "tar",
            "srt",
            "scc",
            "itt",
            "stl",
            "cap",
            "dxfp",
            "xml",
            "dfxp",
            "txt",
            "ttf",
            "rtf",
            "csv",
            "txt",
            "ttml",
            "txt",
        ],
    }

    ext = ext.lower()
    for key, val in mime_type.items():
        if str(ext) in str(val):
            return key


# (dpath: str) -> str:
def exif_data(dpath):
    """
    Retrieve exiftool data
    return match to field if available
    """

    cmd = ["exiftool", dpath]
    try:
        data = subprocess.run(cmd, shell=False, capture_output=True)
        data = data.stdout.decode("latin-1")
        print(data)
    except subprocess.CalledProcessError as err:
        print(err)
        return None
    exif_d = data.split("exiftool', '")[-1]
    exif_md = exif_d.split("']")[0]
    exif_metadata = exif_md.split("\n")
    return exif_metadata


def probe_metadata(arg, stream, fpath):
    """
    Use FFmpeg module to extract
    ffprobe data from file
    """
    if arg == "duration":
        new_args = "DURATION"
    else:
        new_args = arg
    try:
        probe = ffmpeg.probe(fpath)
        for i in probe["streams"]:
            if i["codec_type"] == stream and new_args == "DURATION":
                return i["tags"][new_args]
            return i[new_args]

    except ffmpeg.Error as err:
        print(err)
        return None


# (stream: str, arg: str, dpath: str) -> str:
def get_metadata(stream, arg, dpath):
    """
    Retrieve metadata with subprocess
    for supplied stream/field arg
    """

    cmd: list[str] = [
        "mediainfo",
        "--Full",
        "--Language=raw",
        f"--Output={stream};%{arg}%",
        dpath,
    ]

    meta = subprocess.check_output(cmd)
    return meta.decode("utf-8").strip()


# (dpath: str, policy: str) -> tuple[bool, str]:
def get_mediaconch(dpath, policy):
    """
    Check for 'pass! {path}' in mediaconch reponse
    for supplied file path and policy
    """

    cmd = ["mediaconch", "--force", "-p", policy, dpath]

    meta = subprocess.check_output(cmd).decode("utf-8")
    if meta.startswith(f"pass! {dpath}"):
        return True, meta

    return False, meta


# (filepath: str) -> Optional[str | bytes]:
def get_ms(filepath):
    """
    Retrieve duration as milliseconds if possible
    """
    retry = False
    duration = ""
    cmd = [
        "ffprobe",
        "-v",
        "error",
        "-show_entries",
        "format=duration",
        "-of",
        "default=noprint_wrappers=1:nokey=1",
        filepath,
    ]

    try:
        duration = subprocess.check_output(cmd)
    except Exception as err:
        print(f"Unable to extract duration with FFprobe: {err}")
        retry = True

    if retry:
        cmd = [
            "mediainfo",
            "--Language=raw",
            "-f",
            "--Output=General;%Duration%",
            filepath,
        ]

        try:
            duration = subprocess.check_output(cmd)
        except Exception as err:
            print(f"Unable to extract duration with MediaInfo: {err}")
    if duration:
        return duration.decode("utf-8").rstrip("\n")
    return None


# (filepath: str) -> Optional[str | bytes]:
def get_duration(filepath):
    """
    Retrieve duration field if possible
    """
    retry = False
    duration = ""
    cmd = [
        "ffprobe",
        "-v",
        "error",
        "-show_entries",
        "format=duration",
        "-of",
        "default=noprint_wrappers=1:nokey=1",
        "-sexagesimal",
        filepath,
    ]
    try:
        duration = subprocess.check_output(cmd)
    except subprocess.CalledProcessError as err:
        print(f"Unable to extract duration with FFprobe: {err}")
        retry = True

    if retry:
        cmd = [
            "mediainfo",
            "--Language=raw",
            "-f",
            "--Output=General;%Duration/String3%",
            filepath,
        ]

        try:
            duration = subprocess.check_output(cmd)
        except Exception as err:
            print(f"Unable to extract duration with MediaInfo: {err}")
    if duration:
        return duration.decode("utf-8").rstrip("\n")
    return None


# (log_path: str, level: str, message: str) -> None:
def logger(log_path, level, message):
    """
    Configure and handle logging
    of file events
    """
    log = os.path.basename(log_path).split(".")[-1]
    LOGGER = logging.getLogger(log)
    HDLR = logging.FileHandler(log_path)
    FORMATTER = logging.Formatter("%(asctime)s\t%(levelname)s\t%(message)s")
    HDLR.setFormatter(FORMATTER)
    LOGGER.addHandler(HDLR)
    LOGGER.setLevel(logging.INFO)

    if level == "info":
        LOGGER.info(message)
    elif level == "warning":
        LOGGER.warning(message)
    elif level == "critical":
        LOGGER.critical(message)
    elif level == "error":
        LOGGER.error(message)
    elif level == "exception":
        LOGGER.exception(message)


# (fpath: str) -> Optional[int]:
def get_size(fpath):
    """
    Check the size of given folder path
    return size in kb
    """
    if os.path.isfile(fpath):
        return os.path.getsize(fpath)

    try:
        byte_size: int = sum(
            os.path.getsize(os.path.join(fpath, f))
            for f in os.listdir(fpath)
            if os.path.isfile(os.path.join(fpath, f))
        )
        return byte_size
    except OSError as err:
        print(f"get_size(): Cannot reach folderpath for size check: {fpath}\n{err}")
        return None


# (fpath: str):
def create_md5_65536(fpath):
    """
    Hashlib md5 generation, return as 32 character hexdigest
    """
    try:
        hash_md5 = hashlib.md5()
        with open(fpath, "rb") as fname:
            for chunk in iter(lambda: fname.read(65536), b""):
                hash_md5.update(chunk)
        return hash_md5.hexdigest()

    except Exception as err:
        print(f"{fpath} - Unable to generate MD5 checksum")
        print(err)
        return None


# (fname: str, check_str: str) -> Optional[list[str]]:
def check_global_log(fname, check_str):
    """
    Read global log lines and look for a
    confirmation of deletion from autoingest
    """

    with open(GLOBAL_LOG, "r") as data:
        rows = csv.reader(data, delimiter="\n")
        for row in rows:
            row = row[0].split("\t")
            if fname in str(row) and check_str in str(row):
                print(row)
                return row


# (checksum_path: str, checksum: str, filepath: str, filename: str) -> str:
def checksum_write(checksum_path, checksum, filepath, filename):
    """
    This function writes the checksum into a txt file with correct
    formatting and returns the path to that document
    """
    date_string: str = str(date.today())
    try:
        with open(checksum_path, "w") as fname:
            fname.write(f"{checksum} - {filepath} - {date_string}")
            fname.close()
        return checksum_path
    except Exception as e:
        print(f"{filename} - Unable to write checksum: {checksum_path}\n{e}")
        raise Exception


# (arg: str, output_type: str, filepath: str, mediainfo_path: str) -> str | bool:
def mediainfo_create(arg, output_type, filepath, mediainfo_path):
    """
    Output mediainfo data to text files
    """
    filename: str = os.path.basename(filepath)
    if arg == "-f":
        if output_type == "TEXT":
            out_path = os.path.join(
                mediainfo_path, f"{filename}_{output_type}_FULL.txt"
            )
        elif output_type == "JSON":
            out_path = os.path.join(mediainfo_path, f"{filename}_{output_type}.json")

        command: list[str] = [
            "mediainfo",
            arg,
            "--Details=0",
            f"--Output={output_type}",
            f"--LogFile={out_path}",
            filepath,
        ]
    else:
        if "XML" in output_type:
            out_path = os.path.join(mediainfo_path, f"{filename}_{output_type}.xml")
        elif "EBUCore" in output_type:
            out_path = os.path.join(mediainfo_path, f"{filename}_{output_type}.xml")
        elif "PBCore" in output_type:
            out_path = os.path.join(mediainfo_path, f"{filename}_{output_type}.xml")
        else:
            out_path = os.path.join(mediainfo_path, f"{filename}_{output_type}.txt")

        command = [
            "mediainfo",
            "--Details=0",
            f"--Output={output_type}",
            f"--LogFile={out_path}",
            filepath,
        ]

    try:
        subprocess.call(command)
    except Exception as e:
        print(e)
        raise Exception

    # Check file created has contents
    file_stats = os.stat(out_path)
    file_size = file_stats.st_size
    if file_size > 0:
        return out_path
    else:
        raise Exception


def local_file_search(fpath, fname):
    """
    To assist potential for localised
    file movements within folders -
    checksums/metadata creation
    """
    for root, _, files in os.walk(fpath):
        for file in files:
            if file == fname:
                return os.path.join(root, file)


def send_email(
    email: str, send_email: str, subject: str, body: str, files: str | None
) -> tuple[bool, str | None]:
    """
    automate the process of sending out simple emails
    """
    success = False
    storage = "right size"
    try:
        msg = MIMEMultipart()
        msg["From"] = send_email
        msg["To"] = email
        msg["Subject"] = subject

        if files != "" and files is not None:
            if ".." in files:
                raise Exception("Invalid file path")
            if os.path.getsize(files) <= 274878100:
                with open(files, "rb") as file:
                    attachment_package = MIMEBase("application", "octet-stream")
                    attachment_package.set_payload((file).read())
                    encoders.encode_base64(attachment_package)
                    attachment_package.add_header(
                        "Content-Disposition",
                        f"attachment; filename={files.split('/')[-1]}",
                    )
                    msg.attach(attachment_package)
            else:
                body += f"\n \n User has added an attachment: {files} which is above the recommended size, find a different method to send the file.\n"
                storage = "file is too big"

        msg.attach(MIMEText(body, "plain"))

        with smtplib.SMTP_SSL(SMTP_SERVER, SMTP_PORT, context=CONTEXT) as smtp:
            smtp.login(EMAIL, PASSWORD)
            smtp.sendmail(send_email, email, msg.as_string())

        print(f"Email notification sent to {email}")
        success = True
        if storage == "file is too big":
            return success, "file too big"

        return success, ""

    except Exception as e:
        print(f"Email notification failed in sending: {email}\n{e}")
        return success, e


def check_bst_adjustment(utc_datetime_str: str) -> Optional[list[str]]:
    """
    Passes datetime through timezone change
    for London, adding +1 hours during BST
    Must receive data formatted %Y-%m-%d %H:%M:%S
    """
    format = "%Y-%m-%d %H:%M:%S"
    try:
        dt_utc = datetime.strptime(utc_datetime_str, format).replace(
            tzinfo=timezone.utc
        )
        print(dt_utc)
    except ValueError as err:
        raise ValueError(
            f"Invalid datetime string format: {err}. Expected '%Y-%m-%d %H:%M:%S'"
        )

    london_tz = ZoneInfo("Europe/London")
    dt_london = dt_utc.astimezone(london_tz)
    string_bst = datetime.strftime(dt_london, format)
    return string_bst.split(" ")


def get_current_api():
    """
    Check control json for downtime requests
    based on passed argument
    if not utils.check_control['arg']:
        sys.exit(message)
    """

    try:
        with open(CONTROL_JSON) as control:
            j: dict[str, str] = json.load(control)
            if j["current_api"]:
                api_key = j["current_api"]
                return os.environ.get(api_key)
            else:
                print("No API key found in control json")
                return None
    except FileNotFoundError:
        print(f"Control JSON file not found: {CONTROL_JSON}")
        return None


def check_storage(filepath):
    """
    check if storage is avaliable for use
    Returns bool, or string
    """
    with open(STORAGE_JSON, "r") as storage:
        storage_dict: dict[str, str] = json.load(storage)

    if not storage_dict["all_storage_on"]:
        return False

    for key in storage_dict.keys():
        if filepath.startswith(key):
            return storage_dict[key]

    return "Storage not found"
