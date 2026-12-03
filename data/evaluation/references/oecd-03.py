df = sql("""SELECT time_period, observation FROM dataset_oecd_dsd_lfs_df_ialfs_une_m
WHERE ref_area = 'Spain' AND freq = 'Monthly' AND adjustment = 'Calendar and seasonally adjusted'
AND sex = 'Total' AND age = '15 years or over'
ORDER BY time_period DESC LIMIT 1""")
print(f"The latest seasonally adjusted monthly unemployment rate in Spain is {float(df['observation'][0]):.2f}% ({df['time_period'][0]}).")
