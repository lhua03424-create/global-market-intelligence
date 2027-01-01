"""Bounded, text-only BOJ PDF extraction. No viewer, OCR, scripts or linked content."""
import hashlib
import json
import re
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

from .ofac_evidence import clean, digest

TITLE='Statement on Monetary Policy'
VERSION='boj-statement-v2'
MAX_BYTES=5*1024*1024
MAX_PAGES=10
MAX_TEXT=200000
UNSUPPORTED='UNSUPPORTED_DOCUMENT_TYPE'


class PDFError(ValueError):
    def __init__(self,kind,http_status=None,pages=None):
        self.kind=kind;self.http_status=http_status;self.pages=pages;super().__init__(kind)


def canonical(url):
    try:
        p=urlsplit(url)
        if p.scheme not in ('https','http') or p.netloc!='www.boj.or.jp':return None
        if not re.fullmatch(r'/en/mopo/mpmdeci/mpr_\d{4}/k\d{6}[a-z]\.pdf',p.path):return None
        return urlunsplit(('https',p.netloc,p.path,'',''))
    except (TypeError,ValueError):return None


def valid_url(url):
    return isinstance(url,str) and url.startswith('https://') and canonical(url)==url


def validate_file(data,content_type):
    if content_type.split(';')[0].strip().lower()!='application/pdf':raise PDFError('invalid_content_type')
    if len(data)>MAX_BYTES:raise PDFError('file_too_large')
    if not data.startswith(b'%PDF-'):raise PDFError('invalid_pdf_signature')


def extract(data,content_type='application/pdf'):
    validate_file(data,content_type)
    # Separate process bounds extraction time. pypdf reads text objects only;
    # it does not invoke a PDF viewer or execute JavaScript/forms/attachments.
    with tempfile.TemporaryDirectory(prefix='gmi-boj-') as folder:
        source=Path(folder)/'input.pdf';output=Path(folder)/'text.json'
        source.write_bytes(data)
        try:
            result=subprocess.run([sys.executable,'-m','market_intelligence.boj_pdf',str(source),str(output)],
                stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=30,check=False)
        except subprocess.TimeoutExpired:raise PDFError('pdf_extraction_timeout') from None
        if result.returncode or not output.exists():raise PDFError('UNSUPPORTED_PDF_TEXT')
        if output.stat().st_size>MAX_TEXT*6:raise PDFError('pdf_text_too_large')
        record=json.loads(output.read_text(encoding='utf-8'))
        if record.get('error'):raise PDFError(record['error'],pages=record.get('page_count'))
        return record['pages']


def worker(source,output):
    count=None
    try:
        from pypdf import PdfReader
        reader=PdfReader(source,strict=True)
        if reader.is_encrypted:raise PDFError('encrypted_pdf')
        count=len(reader.pages)
        if count>MAX_PAGES:raise PDFError('page_limit_exceeded')
        pages=[]
        for page in reader.pages:
            text=page.extract_text(extraction_mode='layout') or ''
            pages.append(text)
            if sum(len(p.encode('utf-8')) for p in pages)>MAX_TEXT:raise PDFError('pdf_text_too_large')
        if not pages or any(not p.strip() for p in pages):raise PDFError('UNSUPPORTED_PDF_TEXT')
        if any('\ufffd' in p or '\x00' in p for p in pages):raise PDFError('UNSUPPORTED_PDF_TEXT')
        result={'pages':pages}
    except ImportError:result={'error':'pdf_dependency_missing'}
    except PDFError as error:result={'error':error.kind,'page_count':count}
    except Exception:result={'error':'UNSUPPORTED_PDF_TEXT'}
    Path(output).write_text(json.dumps(result,ensure_ascii=True),encoding='utf-8')


def date(value):
    for fmt in ('%B %d, %Y','%b. %d, %Y','%b %d, %Y','%Y-%m-%d'):
        try:return datetime.strptime(clean(value),fmt).date().isoformat()
        except (ValueError,TypeError):pass
    return None


DATE=r'(?:January|February|March|April|May|June|July|August|September|October|November|December) \d{1,2}, \d{4}'


def official_time(day,raw):
    from zoneinfo import ZoneInfo,ZoneInfoNotFoundError
    result={'raw':raw,'timezone':'Asia/Tokyo','local':None,'utc':None}
    m=re.fullmatch(r'(\d{1,2}):(\d{2})\s*(?:JST|Japan Standard Time)',raw or '')
    if day and m:
        try:
            local=datetime.fromisoformat(day).replace(hour=int(m[1]),minute=int(m[2]),tzinfo=ZoneInfo('Asia/Tokyo'))
            result.update(local=local.isoformat(),utc=local.astimezone(timezone.utc).isoformat())
        except (ValueError,ZoneInfoNotFoundError):pass
    return result


def parse_pages(pages,url):
    if not valid_url(url):raise PDFError('invalid_official_url')
    if not pages or len(pages)>MAX_PAGES:raise PDFError('page_limit_exceeded')
    if sum(len(p.encode('utf-8')) for p in pages)>MAX_TEXT:raise PDFError('pdf_text_too_large')
    if any('\ufffd' in p or not p.strip() for p in pages):raise PDFError('UNSUPPORTED_PDF_TEXT')
    # Keep line-derived paragraphs and exact page provenance. Collapse whitespace only.
    paragraphs=[]
    for number,page in enumerate(pages,1):
        for block in re.split(r'\n\s*\n',page):
            text=clean(block)
            if text and not re.fullmatch(r'\d+',text):paragraphs.append({'page':number,'quote':text,'url':url})
    first=clean(pages[0]);body='\n'.join(c['quote'] for c in paragraphs)
    if TITLE not in first[:1600]:return {'status':UNSUPPORTED,'warnings':[]}
    # Require the title as an actual line, not a historical mention in other documents.
    if not any(clean(line)==TITLE for line in pages[0].splitlines()):raise PDFError('statement_title_not_isolated')
    date_match=re.search(DATE,first[:first.find(TITLE)])
    day=date(date_match[0]) if date_match else None
    timing_match=re.search(r'\b\d{1,2}:\d{2}\s*(?:JST|Japan Standard Time)\b',first[:1600])
    timing=official_time(day,timing_match[0] if timing_match else None)
    if not timing['raw']:
        # Retain explicit release clock, but do not guess its unstated time zone.
        lines=[clean(line) for page in pages for line in page.splitlines()]
        releases=[line for line in lines if re.fullmatch(r'Statement on Monetary Policy\s*--\s*[A-Za-z]+,\s*[A-Za-z]+\s+\d{1,2}\s+at\s+\d{1,2}:\d{2}',line)]
        if len(releases)==1:timing.update(raw=releases[0],timezone_explicit=False)
    def cite(fragment):
        matches=[c for c in paragraphs if fragment in c['quote']]
        if len(matches)==1:return {'url':url,'page':matches[0]['page'],'quote':fragment}
        start=body.find(fragment);end=start+len(fragment);offset=0;locations=[]
        if start>=0:
            for c in paragraphs:
                if offset<end and offset+len(c['quote'])>start:locations.append(c['page'])
                offset+=len(c['quote'])+1
        return {'url':url,'page':min(locations) if locations else None,'end_page':max(locations) if locations else None,'quote':fragment}
    def excerpts(pattern):return [c for c in paragraphs if re.search(pattern,c['quote'],re.I)] or None
    # Dissent/proposals are deliberately separated before final rate extraction.
    dissent=[]
    for paragraph in paragraphs:
        # Separate alternatives from the final directive, even within one PDF page block.
        for sentence in re.split(r'(?<=[.;])\s+(?=[A-Z])',paragraph['quote']):
            if re.search(r'proposed|proposal|dissented|dissenting',sentence,re.I):
                values=re.findall(r'(-?\d+(?:\.\d+)?)\s*percent',sentence,re.I)
                dissent.append({'proposal_text':sentence,'alternative_target':float(values[0]) if len(values)==1 and re.search(r'call rate|target|short.term',sentence,re.I) else None,
                    'unit':'percent' if len(values)==1 else None,'proposer':None,
                    'citation':{'url':url,'page':paragraph['page'],'quote':sentence}})
    # Match explicit final operational directive, never "proposed ... around ...".
    target_pattern=r'The Bank will encourage the uncollateralized overnight call rate to remain at\s+(?:(around|approximately|about)\s+)?(-?\d+(?:\.\d+)?)\s*percent'
    targets=[m for m in re.finditer(target_pattern,body,re.I)
        if not re.search(r'propos|dissent',body[max(0,m.start()-180):m.start()].split('\n')[-1],re.I)]
    rate={'value':None,'unit':None,'expression':None,'action':'unknown','basis_points':None,'effective_date':None,'citations':[]}
    warnings=[]
    if len(targets)==1:
        m=targets[0];rate.update(value=float(m[2]),unit='percent',expression=m[1] or 'exact',citations=[cite(m[0])])
    else:warnings.append('final_overnight_target_missing_or_ambiguous')
    # Actions require explicit policy wording, not inference from adjacent meetings.
    sentences=re.split(r'(?<=[.;])\s+(?=[A-Z])|\n',body)
    for sentence in sentences:
        if re.search(r'propos|dissent|would|could|should|expect|forecast|project|\bmay\b',sentence,re.I):continue
        if not re.search(r'(?:decided|maintain|unchanged|raise|lower|increase|reduce)',sentence,re.I):continue
        if not re.search(r'uncollateralized overnight call rate|short.term (?:policy |interest )?rate',sentence,re.I):continue
        action='maintain' if re.search(r'maintain|unchanged',sentence,re.I) else 'increase' if re.search(r'rais|increas',sentence,re.I) else 'decrease' if re.search(r'lower|reduc',sentence,re.I) else 'unknown'
        if action!='unknown':
            if rate['action'] not in ('unknown',action):warnings.append('ambiguous_rate_action');rate['action']='unknown'
            elif 'ambiguous_rate_action' not in warnings:rate['action']=action
        bp=re.search(r'by (\d+(?:\.\d+)?) basis points',sentence,re.I)
        if bp:rate['basis_points']=float(bp[1])
        effective=re.search(r'(?:effective from|with effect from|effective on|from) ('+DATE+')',sentence,re.I)
        if effective:rate['effective_date']=date(effective[1])
        rate['citations'].append(cite(sentence))
    # A vote belongs to the final operational guideline only, not another tool.
    votes=list(re.finditer(r'(?:by a |by an )?(\d+)\s*[-\u2013]\s*(\d+)\s*(?:majority )?vote',body,re.I))
    vote={'result':'unknown','for_count':None,'against_count':None,'for_members':None,'against_members':None,'citations':[]}
    target_start=targets[0].start() if len(targets)==1 else -1
    preceding=[m for m in votes if 0<=target_start-m.end()<700]
    if len(preceding)==1:
        vote.update(result='majority' if int(preceding[0][2]) else 'unanimous',for_count=int(preceding[0][1]),against_count=int(preceding[0][2]),citations=[cite(preceding[0][0])])
    for field,label in (('for_members','Voting for the action'),('against_members','Voting against the action')):
        matches=[]
        for paragraph in paragraphs:
            m=re.fullmatch(re.escape(label)+r':\s*(.{1,700})',paragraph['quote'],re.I)
            if m and not re.search(r'Voting |propos|dissent|percent|decid|will |guideline',m[1],re.I):matches.append(m[1])
        if len(matches)==1:
            # Keep official member text, do not manufacture a normalized list.
            vote[field]=matches[0];vote['citations'].append(cite(matches[0]))
    rosters=re.findall(r'Voting for the action:\s*(.+?)\.\s*Voting against the action:\s*(.+?)\.',body,re.I)
    if len(rosters)==1:
        for field,text in zip(('for_members','against_members'),rosters[0]):
            names=[clean(n) for n in re.split(r',\s*|\band\b',text) if clean(n)]
            if names and all(re.fullmatch(r'[A-Z][A-Z -]+ [A-Z][a-z]+',n) for n in names):
                vote[field]=names;vote['citations'].append(cite(text))
    rates={}
    for key,name in (('complementary_deposit_facility','Complementary Deposit Facility'),('basic_loan_rate','basic loan rate')):
        entry={'value':None,'unit':None,'effective_date':None,'citations':[]}
        for sentence in sentences:
            if name.lower() not in sentence.lower() or re.search(r'propos|would|could',sentence,re.I):continue
            values=re.findall(r'(-?\d+(?:\.\d+)?)\s*percent',sentence,re.I)
            if len(values)==1:
                if entry['value'] is not None and entry['value']!=float(values[0]):warnings.append(key+'_ambiguous');entry['value']=None
                elif key+'_ambiguous' not in warnings:entry.update(value=float(values[0]),unit='percent')
            effective=re.search(r'(?:effective from|with effect from|effective on|from) ('+DATE+')',sentence,re.I)
            if effective:entry['effective_date']=date(effective[1])
            entry['citations'].append(cite(sentence))
        rates[key]=entry
    meetings=re.findall(r'(?:meeting held on|meeting on|Meeting held on) ('+DATE+')',body)
    meeting={'date':date(meetings[0]),'citation':cite(meetings[0])} if len(set(meetings))==1 else None
    evidence={'official_title':TITLE,'official_url':url,'document_type':'BOJ_STATEMENT_ON_MONETARY_POLICY',
        'statement_date':day,'meeting_date':meeting,'official_time':timing,'overnight_call_rate':rate,
        'vote':vote,'dissenting_proposals':dissent or None,'other_rates':rates,
        'jgb_purchase_policy':excerpts(r'Japanese government bonds|\bJGBs?\b'),
        'etf_jreit_policy':excerpts(r'\bETFs?\b|J.REITs?'),
        'other_policy_tools':excerpts(r'funds.supplying|purchases of CP|corporate bonds|lending facility'),
        'citations':paragraphs,'statement_body':[c['quote'] for c in paragraphs]}
    unknown=[]
    if not day:unknown.append('statement_date')
    if not meeting:unknown.append('meeting_date')
    if not timing['utc']:unknown.append('official_time')
    for key,value in rate.items():
        if value is None or value=='unknown':unknown.append('overnight_call_rate.'+key)
    for key,value in vote.items():
        if value is None or value=='unknown':unknown.append('vote.'+key)
    for name,r in rates.items():
        unknown.extend('other_rates.'+name+'.'+k for k in ('value','unit','effective_date') if r[k] is None)
    evidence['unknown_fields']=sorted(unknown)
    warnings=sorted(set(warnings+['unknown:'+k for k in unknown]))
    return {'status':'PARTIAL' if warnings else 'PARSED','parser_version':VERSION,'warnings':warnings,
        'body_content_hash':digest(sorted(set(evidence['statement_body']))),
        'evidence_input_hash':digest(evidence),'evidence':evidence}


def parse(data,url,content_type='application/pdf',extractor=None):
    validate_file(data,content_type)
    pages=(extractor or extract)(data,content_type)
    result=parse_pages(pages,url)
    result['pdf']={'sha256':hashlib.sha256(data).hexdigest(),'bytes':len(data),'pages':len(pages),'extraction_status':'EXTRACTED'}
    return result


if __name__=='__main__':worker(sys.argv[1],sys.argv[2])
