# -*- coding: UTF-8 -*-

from com.spss.clementine.session.util import ReadTaskSettings, Files
from com.spss.clementine.component.persist import FileType
from com.spss.psapi.core import FileFormat

from java.io import File
from java.net import URI
from java.util import Date

import re, time
import os
import sys

try:
    _THIS_FILE = os.path.abspath(__file__)
except NameError:
    try:
        _THIS_FILE = os.path.abspath(sys._getframe().f_code.co_filename)
    except Exception:
        _THIS_FILE = r"C:\path\to\project1\spss_modeler_example.py"

_SCRIPT_DIR = os.path.dirname(_THIS_FILE)
if _SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _SCRIPT_DIR)

from sql_table_parser import SQLParseError, extract_table_names, extract_tables

def extract_stream_properties_block(content):
    stream_match = re.search(r"<stream[^>]*>", content, re.IGNORECASE)
    if not stream_match:
        return None
    diagram_match = re.search(r"<diagram", content, re.IGNORECASE)
    if diagram_match:
        start = stream_match.start()
        return content[start:diagram_match.start()]
    else:
        return content


def extract_annotation(properties_block):
    match = re.search(r"<annotation>\s*(.*?)\s*</annotation>", properties_block, re.DOTALL | re.IGNORECASE)
    if match:
        text = match.group(1).strip()
        return text if text else ""
    return ""
    
def csv_escape(text):
    escaped = text.replace('"', "'")
    return '"' + escaped + '"'
    
def getAnnot(fileXml):
    return csv_escape(extract_annotation(extract_stream_properties_block(str(fileXml))))

def strip_non_ascii(text):
    result = []
    for i in range(len(text)):
        c = ord(text[i])
        # 32+ (görüntüleneebilir) veya 10/13 (yeni satır) koru
        if c >= 32 or c == 10 or c == 13:
            result.append(text[i])
    return ''.join(result)

def sorgudaki_tablolar(sql_str):
    sql_str = sql_str.upper()
    q = re.sub(r"/\*[^*]*\*+(?:[^*/][^*]*\*+)*/", "", sql_str)
    lines = [line for line in q.splitlines() if not re.match(r"^\s*(--)", line)]
    q = " ".join([re.split(r"--", line)[0] for line in lines])
    q = re.sub(r"\s*,\s*", ", ", q)
    q = re.sub(r"\s*\)\s*", " ) ", q)
    q = re.sub(r"\s*\(\s*", " ( ", q)
    q = re.sub(r"\s*;\s*", " ; ", q)
    q = re.sub(r"[\t]+", " ", q)
    q = re.sub(r"[ ]{2,}", " ", q)
    sql_str = q
    q = re.findall(r"(?<= FROM | JOIN ).+?(?= JOIN | WHERE | SELECT | GROUP | ORDER | UNION | ON | \)|;|$)", sql_str)
    q_create = re.findall(r"(?<=CREATE TABLE ).+?(?= )", sql_str)
    q_drop = re.findall(r"(?<=DROP TABLE ).+?(?= |$)", sql_str)
    q_trunc = re.findall(r"(?<=TRUNCATE TABLE ).+?(?= |$)", sql_str)
    q_insert = re.findall(r"(?<=INSERT INTO ).+?(?= |$)", sql_str)
    temp = []
    for i in q:
        if not re.search(r"\(", i):
            temp.append(("SELECT",i))
    q = temp
    temp = []
    for _,i in q:
        for j in re.split(r",", i):
            temp.append(("SELECT",j))
    q = temp
    temp = []
    for _,i in q:
        if re.search(r" ", i.strip()):
            temp.append(("SELECT",re.split(" ", i.strip())[0]))
        else:
            temp.append(("SELECT",i.strip()))
    q = temp

    if len(q_create)>0:
        for i in q_create:
            q.append(("CREATE",i.strip()))
    if len(q_drop)>0:
        for i in q_drop:
            q.append(("DROP",i.strip()))
    if len(q_trunc)>0:
        for i in q_trunc:
            q.append(("TRUNCATE",i.strip()))
    if len(q_insert)>0:
        for i in q_insert:
            q.append(("INSERT",i.strip()))

    return q


def dizindeki_akislar(directory):
    streams = []
    folders = []

    folders.append(h_repo.getFolder(directory))

    while (len(folders) > 0):
        folder = folders.pop()
        for stream in folder.getFileObjects():
            if stream.getMimeType().getSubType() == "x-vnd.spss-clementine-stream":
                streams.append(stream)

        for f in folder.getFolders():
            folders.append(f)  

    return streams

session = modeler.script.session(   )
stream = modeler.script.stream()
repo = session.getRepository()
h_repo = session.getRepository().getRepositoryHandle()
fileType = FileType.getFileTypeForFileFormat(FileFormat.PROCESSOR_STREAM)

sonuc = open("e:/ATLAS/sonuc.csv","w")
skipped = open("e:/ATLAS/skipped.csv","w")

sonuc.write("PATH;STREAM NAME;LAST MODIFIED BY;LAST MODIFIED DATE;NODE TYPE;NODE ID;DATASOURCE;OWNER;TABLE;ACTION;CREDENTIAL;STREAM ANNOTATION\n")

#'/Repository/TBUGDB/Prod/Projeler' formatında
#'/Repository/TBUGDB/Prod/YGDB091/PERFORMANS_YONETIMI'

dizinler = [
#'/Prod/YGDB102_JOBS',
#'/Repository/TBUGDB/Prod'
'/Repository/TBUGDB/Prod/Projeler/TicariKarZarar'
]

akislar = []
t1 = time.time()
for dizin in dizinler:
    for akis in dizindeki_akislar(dizin):
        akislar.append(akis)
t2 = time.time()

print("Toplam akis sayisi: "  + str(len(akislar)) )
print("Gecen sure: " + str(t2-t1))

i = len(akislar)
for s in akislar:
    t1 = time.time()
    uri = s.toURI()
    rts = ReadTaskSettings(uri,"")

    streamName = s.getName()
    print( str(i) + " : " + streamName )
    i=i-1
    if streamName in ['1_parametrik_KOBI_TIC_DEGER_SEGMENT.str']:
        continue

    try:
        file = session.getAsLocalFile(rts, fileType)
        fileXml = strip_non_ascii(str(Files.readStreamDocument(session, None, file, "")))
        
    except:
        print( streamName + " skipped." )
        skipped.write(str(uri))
        continue

    

    lastSavedBy = str(s.getLastModifiedBy())
    lastSavedDate = str(s.getLastModifiedDate().toInstant())[0:10]
    
    fullPathName = unicode(s.getParentFolderPathFromFullPath(s.getFullPathName()), "utf-8")

    streamAnnotation = getAnnot(fileXml)
    finds = re.findall("((ODBCImportNode)(.*?)(\</properties\>))", str(fileXml), flags=re.DOTALL)
    
    for f in finds:
        f0 = f[0]
        
        nodeID = re.findall("(uid=\")(.*?)(\")", f0, flags=re.DOTALL)[0][1]

        importModeRes = re.findall("(\<importMode\>)(.*)(\<\/importMode\>)", f0, flags=re.DOTALL)
        importMode = importModeRes[0][1] if len(importModeRes) > 0 else ""

        dataSourceRes = re.findall("(\<datasource\>)(.*)(\<\/datasource\>)", f0, flags=re.DOTALL)
        dataSource = dataSourceRes[0][1]  if len(dataSourceRes) > 0 else ""
        
        dataSourceUserRes = re.findall("(\<user\>)(.*)(\<\/user\>)", f0, flags=re.DOTALL)
        dataSourceCredentialRes = re.findall("(\<credential\>)(.*)(\<\/credential\>)", f0, flags=re.DOTALL)
        dataSourceUseCredentialRes = re.findall("(\<useCredential\>)(.*)(\<\/useCredential\>)", f0, flags=re.DOTALL)
        
        user = dataSourceUserRes[0][1]  if len(dataSourceUserRes) > 0 else ""
        credential = dataSourceCredentialRes[0][1]  if len(dataSourceCredentialRes) > 0 else ""
        useCredential = dataSourceUseCredentialRes[0][1]  if len(dataSourceUseCredentialRes) > 0 else ""

        if importMode == "table":
            tableNameRes = re.findall("(\<tableName\>)(.*)(\<\/tableName\>)", f0, flags=re.DOTALL)
            tableName = tableNameRes[0][1] if len(tableNameRes) > 0 else ""
            owner = ""
            if len(tableName.split(".")) == 3:
                owner = tableName.split(".")[0]
                tableName = tableName.split(".")[2]
            elif len(tableName.split(".")) == 2:
                owner = tableName.split(".")[0]
                tableName = tableName.split(".")[1]
            elif len(tableName.split(".")) == 1:
                owner = ""
                tableName = tableName.split(".")[0]
            sonuc.write(fullPathName.encode('utf8') \
                        +";"+ streamName.encode('utf8') \
                        +";"+ lastSavedBy \
                        +";"+ lastSavedDate \
                        +";"+  "KAYNAK" \
                        +";"+ nodeID \
                        +";"+ dataSource \
                        +";"+ owner \
                        +";"+ tableName.encode('utf8').replace('"','') \
                        +";"+ "ODBC_IMPORT" \
                        +";"+ (credential if useCredential == "true" else user) \
                        +";"+ streamAnnotation \
                        + "\n")
        elif importMode == "query":
            queryTextRes = re.findall("(\<queryText\>)(.*)(\<\/queryText\>)",f0,flags=re.DOTALL)
            queryText = queryTextRes[0][1] if len(queryTextRes) > 0 else ""
            action_tables = extract_tables(queryText)

            for action,tableName in action_tables:
                owner = ""
                if len(tableName.split(".")) == 3:
                    owner = tableName.split(".")[0]
                    tableName = tableName.split(".")[2]
                elif len(tableName.split(".")) == 2:
                    owner = tableName.split(".")[0]
                    tableName = tableName.split(".")[1]
                elif len(tableName.split(".")) == 1:
                    owner = ""
                    tableName = tableName.split(".")[0]
                else:
                    pass
                sonuc.write(fullPathName.encode('utf8') \
                            +";"+ streamName.encode('utf8') \
                            +";"+ lastSavedBy \
                            +";"+ lastSavedDate \
                            +";"+  ("KAYNAK" if action == "SELECT" else "") \
                            +";"+ nodeID  \
                            +";"+ dataSource \
                            +";"+ owner \
                            +";"+ tableName.encode('utf8').replace('"','') \
                            +";"+ action \
                            +";"+ (credential if useCredential == "true" else user) \
                            +";"+ streamAnnotation \
                            + "\n")

    finds = re.findall("((ODBCExportNode)(.*?)(\</properties\>))", str(fileXml), flags=re.DOTALL)
    for f in finds:
        f0 = f[0]
        
        nodeID = re.findall("(uid=\")(.*?)(\")", f0, flags=re.DOTALL)[0][1]
        tableNameRes = re.findall("(\<tableName\>)(.*)(\<\/tableName\>)", f0, flags=re.DOTALL)
        tableName = tableNameRes[0][1] if len(tableNameRes) > 0 else ""
        dataSourceRes = re.findall("(\<datasource\>)(.*)(\<\/datasource\>)", f0, flags=re.DOTALL)
        dataSource = dataSourceRes[0][1] if len(dataSourceRes) > 0 else ""

        dataSourceUserRes = re.findall("(\<user\>)(.*)(\<\/user\>)", f0, flags=re.DOTALL)
        dataSourceCredentialRes = re.findall("(\<credential\>)(.*)(\<\/credential\>)", f0, flags=re.DOTALL)
        dataSourceUseCredentialRes = re.findall("(\<useCredential\>)(.*)(\<\/useCredential\>)", f0, flags=re.DOTALL)
        
        user = dataSourceUserRes[0][1]  if len(dataSourceUserRes) > 0 else ""
        credential = dataSourceCredentialRes[0][1]  if len(dataSourceCredentialRes) > 0 else ""
        useCredential = dataSourceUseCredentialRes[0][1]  if len(dataSourceUseCredentialRes) > 0 else ""

        owner = ""
        if len(tableName.split(".")) == 3:
            owner = tableName.split(".")[0]
            tableName = tableName.split(".")[2]
        elif len(tableName.split(".")) == 2:
            owner = tableName.split(".")[0]
            tableName = tableName.split(".")[1]
        elif len(tableName.split(".")) == 1:
            owner = ""
            tableName = tableName.split(".")[0]

        sonuc.write(fullPathName.encode('utf8') 
                    +";"+ streamName.encode('utf8') \
                    +";"+ lastSavedBy \
                    +";"+ lastSavedDate \
                    +";"+  "HEDEF" \
                    +";"+ nodeID  \
                    +";"+ dataSource\
                    +";"+ owner \
                    +";"+ tableName.encode('utf8').replace('"','') \
                    +";"+ "ODBC_EXPORT" \
                    +";"+ (credential if useCredential == "true" else user) \
                    +";"+ streamAnnotation \
                    +"\n")

    sonuc.flush()
    t2 = time.time()

sonuc.close()
skipped.close()


tum_akislar = open("e:/ATLAS/akis_dizin.csv", "w")
tum_akislar.write("AKIS_DIZIN;AKIS_AD;LASTSAVEDBY;LASTSAVEDDATE\n")

i = len(akislar)
for s in akislar:
    streamName = s.getName()
    lastSavedBy = str(s.getLastModifiedBy())
    lastSavedDate = str(s.getLastModifiedDate().toInstant())[0:10]
    fullPathName = unicode(s.getParentFolderPathFromFullPath(s.getFullPathName()), "utf-8")

    tum_akislar.write(fullPathName + ";" + streamName + ";" + lastSavedBy +";"+ lastSavedDate + "\n")
    i=i-1

tum_akislar.close()



#stream.findByType("table","TRUNC").run(None)
#stream.findByType("databaseexport","EXPORT_DW").run(None)
