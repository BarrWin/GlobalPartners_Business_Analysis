"""Step 1-2: integrity check and profiling of the three source CSVs. Run: python notebooks/profile_source_data.py"""
import pandas as pd, sys
import os
U=os.path.join(os.path.dirname(__file__),'..','data','raw','')
oi=pd.read_csv(U+'order_items.csv', dtype=str, keep_default_na=False)
oo=pd.read_csv(U+'order_item_options.csv', dtype=str, keep_default_na=False)
dd=pd.read_csv(U+'date_dim.csv', dtype=str, keep_default_na=False)
def prof(df,name):
    print(f'\n=== {name}: {len(df)} rows, {df.shape[1]} cols, full-dup rows={df.duplicated().sum()}')
    for c in df.columns:
        s=df[c]; print(f'  {c:22s} blank={ (s.str.strip()=="").sum():7d} distinct={s.nunique():7d} sample={s[s!=""].head(2).tolist()}')
prof(oi,'order_items'); prof(oo,'order_item_options'); prof(dd,'date_dim')
# numeric
for df,cols in [(oi,['ITEM_PRICE','ITEM_QUANTITY']),(oo,['OPTION_PRICE','OPTION_QUANTITY'])]:
    for c in cols:
        x=pd.to_numeric(df[c],errors='coerce'); print(c,'non-numeric',x.isna().sum()-(df[c]=="").sum(),'min',x.min(),'max',x.max(),'neg',(x<0).sum(),'zero',(x==0).sum())
t=pd.to_datetime(oi.CREATION_TIME_UTC,format='ISO8601',errors='coerce',utc=True)
print('time bad',t.isna().sum(),'range',t.min(),t.max())
print('IS_LOYALTY',oi.IS_LOYALTY.value_counts().to_dict()); print('CURRENCY',oi.CURRENCY.value_counts().to_dict()); print('APP',oi.APP_NAME.value_counts().head(10).to_dict())
print('CATEGORY',oi.ITEM_CATEGORY.value_counts().head(25).to_dict())
print('restaurants',oi.RESTAURANT_ID.nunique(),'orders',oi.ORDER_ID.nunique(),'users',oi.USER_ID.replace('',pd.NA).nunique())
k=oi.duplicated(['ORDER_ID','LINEITEM_ID']).sum(); print('dup order+lineitem in items',k)
print('lineitem_id unique?',oi.LINEITEM_ID.nunique()==len(oi), oi.LINEITEM_ID.duplicated().sum())
# orders with mixed users / loyalty
g=oi.groupby('ORDER_ID').agg(u=('USER_ID','nunique'),r=('RESTAURANT_ID','nunique'),l=('IS_LOYALTY','nunique'),t=('CREATION_TIME_UTC','nunique'))
print('orders w/ >1 user',(g.u>1).sum(),'>1 rest',(g.r>1).sum(),'>1 loyalty',(g.l>1).sum(),'>1 time',(g.t>1).sum())
print('rows blank user',(oi.USER_ID=="").sum(),'orders blank user',oi[oi.USER_ID==""].ORDER_ID.nunique())
# loyalty vs card
print(pd.crosstab(oi.IS_LOYALTY, oi.PRINTED_CARD_NUMBER!=""))
# user loyalty consistency
ul=oi[oi.USER_ID!=""].groupby('USER_ID').IS_LOYALTY.nunique(); print('users w/ both loyalty values',(ul>1).sum())
# options join
ki=set(zip(oi.ORDER_ID,oi.LINEITEM_ID)); ko=list(zip(oo.ORDER_ID,oo.LINEITEM_ID))
orph=sum(1 for k in ko if k not in ki); print('option rows orphan',orph)
print('items with options', len(set(ko)&ki))
print('options full dups',oo.duplicated().sum())
neg=pd.to_numeric(oo.OPTION_PRICE,errors='coerce')<0
print('neg option groups',oo[neg].OPTION_GROUP_NAME.value_counts().head(10).to_dict()); print('neg option names',oo[neg].OPTION_NAME.value_counts().head(10).to_dict())
print('orders with discount', oo[neg].ORDER_ID.nunique())
# date_dim
d=pd.to_datetime(dd.date_key,format='%d-%m-%Y',errors='coerce'); print('date bad',d.isna().sum(),d.min(),d.max(),'days',d.nunique())
od=t.dt.tz_convert(None).dt.normalize(); print('order dates outside dim',(~od.isin(set(d))).sum(), 'order date range', od.min(), od.max())
# week check
print('week vs iso mismatches',(dd.week.astype(int)!=d.dt.isocalendar().week.values).sum())
print('weird prices', oi[pd.to_numeric(oi.ITEM_PRICE,errors="coerce")>100][['ITEM_NAME','ITEM_PRICE']].head(5).to_dict('records'))
