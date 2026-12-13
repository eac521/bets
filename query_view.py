"""
Query tab: ad hoc SQL against nba.db through a read-only connection (mode=ro + query_only), so nothing typed here can
change the database. Results stay in session state, so other widgets don't rerun the query.
Top: saved queries from queries/*.sql, one input box per :named parameter, result and a chart builder.
Below: free-form SQL, same result + chart.
Rendered by app.py as its fourth tab: query_view.render().

Saved query file format (queries/<name>.sql):
    -- Title shown in the dropdown            (first line; the file name is used if it isn't a comment)
    -- :game_date = 2026-12-12                (optional default for a parameter; repeat per parameter)
    SELECT ... WHERE game_date = :game_date
"""
import datetime as dt
import os
import re
import sqlite3
import time
import altair as alt
import pandas as pd
import streamlit as st

from nba import NBAbase

DB_PATH = NBAbase.base().db
QUERY_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'queries')
MAX_SECONDS = 30      # a query running longer is cancelled (it would hold this session until it finished)
MAX_ROWS = 10000      # rows shown; the CSV download has them all
CHARTS = ['Line', 'Bar', 'Scatter', 'Histogram']


def read_only_conn():
    conn = sqlite3.connect(f'file:{DB_PATH}?mode=ro', uri=True, check_same_thread=False)
    conn.execute('PRAGMA query_only = ON')
    return conn


def run_query(sql, params=None):
    '''Runs one statement read-only with a time limit. Output: (DataFrame, seconds) or raises the sqlite error.'''
    conn = read_only_conn()
    start = time.time()
    conn.set_progress_handler(lambda: 1 if time.time() - start > MAX_SECONDS else 0, 10000)  # nonzero = interrupt
    try:
        df = pd.read_sql(sql, conn, params=params)
    finally:
        conn.close()
    return df, time.time() - start


@st.cache_data(ttl=3600)
def schema():
    '''Tables and views with their columns, for the reference list.'''
    conn = read_only_conn()
    try:
        objs = pd.read_sql("SELECT name, type FROM sqlite_master WHERE type IN ('table', 'view') AND name NOT LIKE 'sqlite_%' ORDER BY type, name", conn)
        cols = {n: ', '.join(r[1] for r in conn.execute(f'PRAGMA table_info("{n}")')) for n in objs.name}
    finally:
        conn.close()
    return objs.assign(columns=objs.name.map(cols))


def param_names(sql):
    '''The :named parameters of a query, in order of first use. String literals and comments are skipped,
    so '19:30' or a ":note" in a comment isn't a parameter.'''
    code = re.sub(r"'(?:[^']|'')*'|--[^\n]*|/\*.*?\*/", ' ', sql, flags=re.S)
    return list(dict.fromkeys(re.findall(r'(?<![:\w]):([A-Za-z_]\w*)', code)))


def load_presets(folder=None):
    '''Saved queries: {title: {'sql', 'params', 'defaults', 'file'}}, sorted by title.'''
    out, folder = {}, folder or QUERY_DIR
    for f in sorted(os.listdir(folder)) if os.path.isdir(folder) else []:
        if not f.endswith('.sql'):
            continue
        with open(os.path.join(folder, f)) as fh:
            sql = fh.read()
        first = sql.lstrip().split('\n', 1)[0]
        title = first[2:].strip() if first.startswith('--') and not first[2:].strip().startswith(':') else f[:-4].replace('_', ' ')
        defaults = dict(re.findall(r'^--\s*:(\w+)\s*=\s*(.*?)\s*$', sql, flags=re.M))
        out[title] = {'sql': sql, 'params': param_names(sql), 'defaults': defaults, 'file': f}
    return dict(sorted(out.items()))


def to_value(text):
    '''Box text -> int / float when it is numeric, else str. A number bound as text compares as text against a
    computed column (no affinity), e.g. HAVING COUNT(*) >= '10' is always true.'''
    t = text.strip()
    for cast in (int, float):
        try:
            return cast(t)
        except ValueError:
            pass
    return t


def param_inputs(preset, key):
    '''One input per parameter: a date picker for names containing "date", a text box otherwise. Output: {name: value}.'''
    vals = {}
    cols = st.columns(min(len(preset['params']), 4) or 1)
    for i, p in enumerate(preset['params']):
        d = preset['defaults'].get(p, '')
        with cols[i % len(cols)]:
            if 'date' in p.lower():
                default = dt.date.fromisoformat(d) if re.fullmatch(r'\d{4}-\d{2}-\d{2}', d) else dt.date.today()
                vals[p] = st.date_input(p, value=default, key=f'{key}_{p}').isoformat()
            else:
                vals[p] = to_value(st.text_input(p, value=d, key=f'{key}_{p}'))
    return vals


def execute(key, sql, params=None):
    '''Runs the query and keeps the result (or error) in session state under key.'''
    try:
        st.session_state[f'{key}_result'] = run_query(sql, params)
        st.session_state.pop(f'{key}_error', None)
    except Exception as e:
        st.session_state[f'{key}_error'] = f'Query cancelled after {MAX_SECONDS}s.' if 'interrupted' in str(e) else str(e)
        st.session_state.pop(f'{key}_result', None)


def chart_builder(df, key):
    '''Chart type, x, y (one or more numeric columns) and an optional color column; draws with Altair.'''
    if df.empty:
        return
    num = df.select_dtypes('number').columns.tolist()
    c1, c2, c3, c4 = st.columns(4)
    kind = c1.selectbox('Chart', CHARTS, key=f'{key}_kind')
    x = c2.selectbox('X' if kind != 'Histogram' else 'Column', df.columns.tolist() if kind != 'Histogram' else num or df.columns.tolist(), key=f'{key}_x')
    ys = [] if kind == 'Histogram' else c3.multiselect('Y', num, default=[c for c in num if c != x][:1], key=f'{key}_y')
    color = c4.selectbox('Color', ['(none)'] + df.columns.tolist(), key=f'{key}_color')
    color = None if color == '(none)' else color
    data = df.head(MAX_ROWS)
    if kind == 'Histogram':
        enc = {'x': alt.X(x, bin=alt.Bin(maxbins=40)), 'y': 'count()'}
        ch = alt.Chart(data).mark_bar()
    else:
        if not ys:
            st.caption('Pick a Y column.')
            return
        if len(ys) > 1:  # several y columns: long form, one series per column
            data = data.melt(id_vars=[c for c in {x, color} if c], value_vars=ys, var_name='series', value_name='value')
            y, color = 'value', color or 'series'
        else:
            y = ys[0]
        ch = {'Line': alt.Chart(data).mark_line(point=True), 'Bar': alt.Chart(data).mark_bar(),
              'Scatter': alt.Chart(data).mark_circle(size=60)}[kind]
        enc = {'x': x, 'y': y}
    if color:
        enc['color'] = color
    st.altair_chart(ch.encode(**enc, tooltip=list(data.columns)[:8]).interactive(), width='stretch')


def show_result(key):
    if f'{key}_error' in st.session_state:
        st.error(st.session_state[f'{key}_error'])
    elif f'{key}_result' in st.session_state:
        df, secs = st.session_state[f'{key}_result']
        more = f' · showing the first {MAX_ROWS:,}' if len(df) > MAX_ROWS else ''
        st.caption(f'{len(df):,} rows · {secs:.2f}s{more}')
        st.dataframe(df.head(MAX_ROWS), hide_index=True, width='stretch')
        st.download_button('Download CSV', df.to_csv(index=False), file_name=f'{key}.csv', mime='text/csv', key=f'{key}_csv')
        with st.expander('Chart', expanded=True):
            chart_builder(df, key)


@st.fragment  # its widgets rerun only this tab
def render():
    st.caption(f'Read-only: writes are rejected. Queries stop after {MAX_SECONDS}s; up to {MAX_ROWS:,} rows are shown.')

    st.subheader('Saved queries')
    presets = load_presets()
    if not presets:
        st.caption(f'No .sql files in {QUERY_DIR}.')
    else:
        title = st.selectbox('Query', list(presets), key='preset_pick')
        preset = presets[title]
        with st.form('preset_form', border=False):
            vals = param_inputs(preset, f'p_{preset["file"]}')
            run = st.form_submit_button('Run', type='primary')
        with st.expander(f'SQL ({preset["file"]})'):
            st.code(preset['sql'], language='sql')
        if run:
            execute('preset', preset['sql'], vals)
            st.session_state['preset_ran'] = title
        if st.session_state.get('preset_ran') == title:  # a result from another preset isn't shown under this one
            show_result('preset')

    st.divider()
    st.subheader('Free-form SQL')
    with st.expander('Tables and columns'):
        st.dataframe(schema(), hide_index=True, width='stretch')
    with st.form('query_form', border=False):
        sql = st.text_area('SQL', height=180, key='query_sql', placeholder='SELECT * FROM bets ORDER BY date DESC LIMIT 50')
        run = st.form_submit_button('Run', type='primary')
    if run and sql.strip():
        execute('query', sql)
    show_result('query')
