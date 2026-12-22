"""Approved reports only. The demo reads two fixed synthetic export pairs."""
import os
import time
from decimal import Decimal
from pathlib import Path
import pandas as pd
import streamlit as st
from reconiq.security.access import roles
from reconiq.storage.warehouse import warehouse

st.set_page_config(page_title='ReconIQ · Reporting',page_icon='◈',layout='wide')
demo=os.getenv('RECON_DASHBOARD_DEMO')=='1'
root=Path(__file__).resolve().parents[2]/'work/spark-demo/work'


def authorize():
    if demo:
        return {'viewer'}
    if not st.user.is_logged_in:
        st.title('ReconIQ')
        if st.button('Sign in with your organization'):
            st.login()
        st.stop()
    if st.sidebar.button('Sign out'):
        st.logout()
    claims=dict(st.user.to_dict())
    permissions=roles(claims)
    if not permissions or float(claims.get('exp',0))<=time.time():
        st.error('Session expired or no reporting role assigned.')
        st.stop()
    return permissions


def choices():
    if demo:
        return [('daily20250115',1),('spark100000',1)]
    with warehouse() as pg:
        pg.execute('set transaction read only')
        return pg.execute('select batch,rev from publications order by created desc').fetchall()


def fetch(batch,rev,auditor):
    if demo:
        name=f'{batch}-v{rev}'
        return (pd.read_csv(root/(name+'.csv'),dtype={'balance':str}),
                pd.read_csv(root/(name+'-exceptions.csv')),[])
    with warehouse() as pg:
        pg.execute('set transaction read only')
        rows=pg.execute("""select day,category,currency,records,balance::text from summary
            where batch=%s and rev=%s order by day,category,currency""",(batch,rev)).fetchall()
        quality=pg.execute("""select scope,classification,records from exception_summary
            where batch=%s and rev=%s""",(batch,rev)).fetchall()
        events=pg.execute("""select step,actor,logged from events where batch=%s and rev=%s
            order by step""",(batch,rev)).fetchall() if auditor else []
        return (pd.DataFrame(rows,columns=['day','category','currency','records','balance']),
                pd.DataFrame(quality,columns=['scope','classification','count']),events)


rights=authorize()
st.sidebar.title('◈  ReconIQ')
st.sidebar.caption('SYNTHETIC DEMO' if demo else 'APPROVED REPORTS')
options=choices()
if not options:
    st.info('No published reports yet.')
    st.stop()
batch,rev=st.sidebar.selectbox('Reporting batch',options,format_func=lambda x:f'{x[0]} · v{x[1]}')
data,quality,events=fetch(batch,rev,'auditor' in rights)
st.caption('FINANCE  /  RECONCILIATION')
st.title('Payment reconciliation')
st.caption(f'{batch}   ·   Revision {rev}   ·   Approved')
counts=quality[quality.scope=='payments'].set_index('classification')['count']
total=int(counts.sum())
ok=int(counts.get('OK',0))
for col,label,value in zip(st.columns(4),['Payments','Matched','Exceptions','Match rate'],
                           [f'{total:,}',f'{ok:,}',f'{total-ok:,}',f'{ok/total:.2%}' if total else '—']):
    col.metric(label,value,border=True)
st.progress(ok/max(total,1))
left,right=st.columns([3,2],gap='large')
with left:
    st.subheader('Approved payments')
    if not data.empty:
        currency=st.sidebar.selectbox('Currency',sorted(data.currency.unique()))
        filtered=data[data.currency==currency]
        amount=sum(map(Decimal,filtered.balance))
        st.write(f'**{currency} {amount:,.2f}** across {filtered.records.sum():,} matched payments')
        st.bar_chart(filtered.groupby('category').records.sum(),color='#087F78',height=260)
with right:
    st.subheader('Exceptions across all currencies')
    failures=counts.drop('OK',errors='ignore').sort_values(ascending=False)
    for rule,n in failures.items():
        st.progress(int(n)/max(total-ok,1),text=f'{rule.replace("_"," ").title()} · {int(n):,}')
    if failures.empty:
        st.success('No exceptions')
if not data.empty:
    st.subheader('Report detail')
    st.dataframe(filtered[['day','category','currency','records','balance']],hide_index=True)
    st.download_button('Download selected currency',filtered.to_csv(index=False),f'{batch}-v{rev}-{currency}.csv','text/csv')
if events:
    st.subheader('Approval history')
    st.dataframe(pd.DataFrame(events,columns=['Step','Actor','Recorded']),hide_index=True)
