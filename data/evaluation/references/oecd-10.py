df = sql("""SELECT counterpart_area, observation FROM dataset_oecd_dsd_bimts_df_bimts_hs2017_2d
WHERE ref_area = 'Italy' AND time_period = 2022 AND trade_flow = 'Exports' AND adjustment = 'Balanced value' AND product_hs = 'Total'
AND counterpart_area <> 'World' ORDER BY observation DESC LIMIT 6""")
print("Largest partners for Italian merchandise exports in 2022 (million US dollars, balanced value; the World aggregate excluded):")
for _, r in df.iterrows():
    print(f"{r['counterpart_area']}: {float(r['observation']):,.1f}")
