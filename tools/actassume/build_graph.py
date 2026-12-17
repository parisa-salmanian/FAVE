"""Build + cache a walk graph (csr) for a city with a wide buffer (POIs beyond the kommun). Uses the fixed
tools/local_osm_graph.py (cycleway+foot fix 16 Dec). Output: <OUT>/graph_<city>.npz (node lon/lat, csr)."""
import sys, numpy as np, scipy.sparse as sp
sys.path.insert(0,'/Users/pasaaa/Projects/FAVE'); sys.path.insert(0,'/Users/pasaaa/Projects/FAVE/tools')
from api.robustness import model
from local_osm_graph import graph_from_local_pbf, DEFAULT_PBF
city, out = sys.argv[1], sys.argv[2]
I=model.inputs(city); ll=I['ll'][I['pop']>0]
s,w,n,e=ll[:,1].min()-.06,ll[:,0].min()-.11,ll[:,1].max()+.06,ll[:,0].max()+.11
G=graph_from_local_pbf(DEFAULT_PBF,(s,w,n,e),'walk')
nodes=list(G.nodes); idx={v:i for i,v in enumerate(nodes)}
xy=np.array([[G.nodes[v]['x'],G.nodes[v]['y']] for v in nodes])
best={}
for u,v,k in G.edges(data='length'):
    a,b=sorted((idx[u],idx[v]))
    if a!=b and (a,b) not in best or (a!=b and k<best[(a,b)]): best[(a,b)]=k   # shortest of parallel edges
ab=np.array(list(best.keys())); d=np.array(list(best.values()))
A=sp.coo_matrix((np.r_[d,d],(np.r_[ab[:,0],ab[:,1]],np.r_[ab[:,1],ab[:,0]])),shape=(len(nodes),)*2).tocsr()  # undirected, no duplicates
np.savez_compressed(f'{out}/graph_{city}.npz',xy=xy,data=A.data,indices=A.indices,indptr=A.indptr,shape=A.shape,bbox=[s,w,n,e])
print(city,'nodes',len(nodes),'bbox',[round(x,3) for x in (s,w,n,e)])
