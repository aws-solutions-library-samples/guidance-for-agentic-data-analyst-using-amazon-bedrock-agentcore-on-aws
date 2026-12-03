df = sql("""SELECT ref_area, observation FROM dataset_oecd_dsd_batis_df_batis
WHERE counterpart_area = 'United Kingdom' AND time_period = 2022 AND trade_flow = 'Exports'
AND service = 'Services' AND adjustment = 'Balanced' AND ref_area NOT IN ('World', 'European Union (27 countries from 01/02/2020)')
ORDER BY observation DESC LIMIT 6""")
print("Largest total services exporters to the United Kingdom in 2022 (million US dollars, balanced; aggregates excluded):")
for _, r in df.iterrows():
    print(f"{r['ref_area']}: {float(r['observation']):,.1f}")
