df = query_handler.query_dataset('ons.weekly-deaths-age-sex', {
    'agegroups': '100+',
    'registrationoroccurrence': 'Occurrences',
    'sex': 'All'
})

df['week_num'] = df['week'].str.extract('(\d+)').astype(int)

england = df[df['geography'] == 'England']
wales = df[df['geography'] == 'Wales']

england_latest = england.sort_values(['time', 'week_num']).iloc[-1]
wales_latest = wales[(wales['time'] == england_latest['time']) & (wales['week_num'] == england_latest['week_num'])].iloc[0]
total = england_latest['observation'] + wales_latest['observation']

print(f"According to the latest available ONS weekly deaths data (Week {england_latest['week_num']} of {england_latest['time']}) there were {total:.0f} deaths of people aged 100 or over in England and Wales.")
