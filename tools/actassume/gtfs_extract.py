"""Extract a city's timetable connections from GTFS Sverige 2 (sweden-20261110.zip, Tuesday) for a time window.
Output npz: stops (lon/lat), connections (dep_stop, arr_stop, dep_s, arr_s, trip) sorted by dep_s, footpaths.
usage: gtfs_extract.py <graph_<city>.npz> <out.npz> [t0=09:00] [t1=12:30]"""
import sys, zipfile, io, numpy as np, pandas as pd
from scipy.spatial import cKDTree
GTFS = '/Users/pasaaa/Projects/FAVE_novelty_notes/35_data_first_problem_hunt_16dec/extdata_small/gtfs/sweden-20261110.zip'
DAY, WD = '20261110', 'tuesday'
g = np.load(sys.argv[1]); s, w, n, e = g['bbox']; out = sys.argv[2]
t0 = sum(int(x) * m for x, m in zip((sys.argv[3] if len(sys.argv) > 3 else '09:00').split(':'), (3600, 60)))
t1 = sum(int(x) * m for x, m in zip((sys.argv[4] if len(sys.argv) > 4 else '12:30').split(':'), (3600, 60)))
z = zipfile.ZipFile(GTFS)
st = pd.read_csv(z.open('stops.txt'), dtype={'stop_id': str})
st = st[(st.stop_lat >= s) & (st.stop_lat <= n) & (st.stop_lon >= w) & (st.stop_lon <= e)].reset_index(drop=True)
sidx = {sid: i for i, sid in enumerate(st.stop_id)}
cal = pd.read_csv(z.open('calendar.txt'), dtype=str)
act = set(cal[(cal.start_date <= DAY) & (cal.end_date >= DAY) & (cal[WD] == '1')].service_id)
cd = pd.read_csv(z.open('calendar_dates.txt'), dtype=str); cd = cd[cd.date == DAY]
act |= set(cd[cd.exception_type == '1'].service_id); act -= set(cd[cd.exception_type == '2'].service_id)
tr = pd.read_csv(z.open('trips.txt'), dtype=str, usecols=['trip_id', 'service_id'])
trips = set(tr[tr.service_id.isin(act)].trip_id)
print('stops in bbox', len(st), 'active trips (national)', len(trips), flush=True)
def sec(x):
    h, m, s_ = x.str.split(':', expand=True).astype(int).values.T; return h * 3600 + m * 60 + s_
parts = []
for ch in pd.read_csv(z.open('stop_times.txt'), dtype={'trip_id': str, 'stop_id': str}, usecols=['trip_id', 'arrival_time', 'departure_time', 'stop_id', 'stop_sequence'], chunksize=2_000_000):
    ch = ch[ch.stop_id.isin(sidx) & ch.trip_id.isin(trips)]
    if len(ch): parts.append(ch)
S = pd.concat(parts); S['a'] = sec(S.arrival_time); S['d'] = sec(S.departure_time)
S = S.sort_values(['trip_id', 'stop_sequence'])
nx_ = S.groupby('trip_id').shift(-1)
m = nx_.stop_id.notna() & (S.d >= t0 - 1800) & (S.d <= t1)
C = pd.DataFrame(dict(u=S.stop_id[m].map(sidx).values, v=nx_.stop_id[m].map(sidx).values, d=S.d[m].values, a=nx_.a[m].astype(int).values, trip=S.trip_id[m].values))
C = C[C.a >= C.d]; C['trip'] = pd.factorize(C.trip)[0]; C = C.sort_values('d').reset_index(drop=True)
xy = st[['stop_lon', 'stop_lat']].values; sc = np.array([111320 * np.cos(np.radians(xy[:, 1].mean())), 110540])
pr = cKDTree(xy * sc).query_pairs(300, output_type='ndarray'); dd = np.hypot(*((xy[pr[:, 0]] - xy[pr[:, 1]]) * sc).T)
np.savez_compressed(out, stops=xy, u=C.u.values, v=C.v.values, d=C.d.values, a=C.a.values, trip=C.trip.values, fp=pr, fpd=dd, t0=t0, t1=t1)
print('connections', len(C), 'trips', C.trip.nunique(), 'footpaths', len(pr))
