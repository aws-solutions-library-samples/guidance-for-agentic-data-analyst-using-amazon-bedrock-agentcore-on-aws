df = sql("""SELECT ref_area, time_period, observation FROM dataset_oecd_dsd_lfs_df_ialfs_une_m
WHERE ref_area IN ('Spain', 'France', 'Italy') AND freq = 'Monthly' AND adjustment = 'Calendar and seasonally adjusted'
AND sex = 'Total' AND age = '15 years or over'""")
latest = df['time_period'].max()
df = df[df['time_period'] == latest].copy()
df['observation'] = df['observation'].astype(float)
df = df.sort_values('observation', ascending=False)
print(f"In {latest} (seasonally adjusted) the highest unemployment rate was in {df.iloc[0]['ref_area']}. Rates: "
      + ', '.join(f"{r['ref_area']} {r['observation']:.2f}%" for _, r in df.iterrows()))
