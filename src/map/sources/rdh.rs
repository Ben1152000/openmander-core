//! Redistricting Data Hub election results disaggregated to 2020 Census blocks.
//!
//! RDH column names encode the contest. Two styles are recognized:
//!
//! - `G24PREDHAR`: `G` + year + office(3) + party(1) + candidate(3) (TX, OH, VA, ...)
//! - `GCON02DFIL`: `G` + `CON` + district + party(1) + candidate(3) (US House, no year;
//!   at-large states use `AL` for the district, e.g. `GCONALDMCB`)
//! - `PREDEM24`:   office(3) + party(3) + year (WI)
//!
//! Candidates are summed into `E_<YY>_<OFFICE>_{Dem,Rep,Total}`: Dem/Rep are the D/R
//! candidates, Total is every candidate in the contest. All US House districts are
//! combined into one `CONG` contest. Offices not in [`OFFICES`] (state legislature,
//! judicial, ballot questions) are skipped unless added through `offices`.

use std::collections::{BTreeMap, HashMap};
use std::io::Read;

use anyhow::{Context, Result, anyhow, bail, ensure};

use crate::map::BlockData;

/// RDH office code → openmander office name (as in `E_<YY>_<OFFICE>_*`).
pub const OFFICES: [(&str, &str); 13] = [
    ("PRE", "PRES"), ("USS", "SEN"), ("CON", "CONG"), ("USH", "CONG"),
    ("GOV", "GOV"), ("LTG", "LTG"), ("ATG", "AG"), ("SOS", "SOS"),
    ("TRE", "TREAS"), ("AUD", "AUD"), ("CMP", "CMPTR"), ("COM", "CMPTR"),
    ("INS", "INS"),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Party { Dem, Rep, Other }

fn is_upper(s: &str) -> bool { !s.is_empty() && s.bytes().all(|b| b.is_ascii_uppercase()) }
fn is_digits(s: &str) -> bool { !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) }
fn is_upper_or_digit(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

/// Parse one header into (year if present, office code, party).
fn parse_header(h: &str) -> Option<(Option<String>, String, Party)> {
    let h = h.trim();
    if !h.is_ascii() { return None }
    let party1 = |p: &str| match p { "D" => Party::Dem, "R" => Party::Rep, _ => Party::Other };
    if h.len() == 10 && h.starts_with("GCON") && (is_digits(&h[4..6]) || &h[4..6] == "AL") && is_upper(&h[6..7])
        && is_upper_or_digit(&h[7..10])
    {
        return Some((None, "CON".into(), party1(&h[6..7])));
    }
    if h.len() == 10 && h.starts_with('G') && is_digits(&h[1..3]) && is_upper(&h[3..6])
        && is_upper(&h[6..7]) && is_upper_or_digit(&h[7..10])
    {
        return Some((Some(h[1..3].into()), h[3..6].into(), party1(&h[6..7])));
    }
    if h.len() == 8 && is_upper(&h[0..3]) && is_upper(&h[3..6]) && is_digits(&h[6..8]) {
        let party = match &h[3..6] { "DEM" => Party::Dem, "REP" => Party::Rep, _ => Party::Other };
        return Some((Some(h[6..8].into()), h[0..3].into(), party));
    }
    None
}

/// Map each contest `E_<YY>_<OFFICE>` to its candidate columns `(index, party)`.
/// `year` (two or four digits) is needed only when US House columns carry no year and the
/// other columns don't settle it.
pub(crate) fn parse_columns(
    headers: &[String],
    year: Option<u16>,
    offices: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, Vec<(usize, Party)>>> {
    let mut names: HashMap<String, String> = OFFICES.iter()
        .map(|&(k, v)| (k.to_string(), v.to_string()))
        .collect();
    names.extend(offices.iter().map(|(k, v)| (k.clone(), v.clone())));

    let parsed: Vec<(usize, Option<String>, String, Party)> = headers.iter().enumerate()
        .filter_map(|(i, h)| parse_header(h).map(|(yy, office, party)| (i, yy, office, party)))
        .filter(|(_, _, office, _)| names.contains_key(office))
        .collect();

    let mut year = year.map(|y| format!("{:02}", y % 100));
    if year.is_none() && parsed.iter().any(|(_, yy, _, _)| yy.is_none()) {
        let mut years: Vec<&String> = parsed.iter().filter_map(|(_, yy, _, _)| yy.as_ref()).collect();
        years.sort();
        years.dedup();
        if years.len() != 1 {
            bail!("can't tell the election year of the US House columns (other columns: {years:?}); set `year`");
        }
        year = Some(years[0].clone());
    }

    let mut contests: BTreeMap<String, Vec<(usize, Party)>> = BTreeMap::new();
    for (i, yy, office, party) in parsed {
        let yy = yy.or_else(|| year.clone()).expect("year resolved above");
        contests.entry(format!("E_{yy}_{}", names[&office])).or_default().push((i, party));
    }
    Ok(contests)
}

/// Read an RDH block file into openmander election series.
pub(crate) fn read_rdh_block_csv(
    reader: &mut dyn Read,
    id_col: &str,
    year: Option<u16>,
    offices: &BTreeMap<String, String>,
) -> Result<BlockData> {
    let mut rdr = csv::ReaderBuilder::new().has_headers(true).from_reader(reader);
    let headers: Vec<String> = rdr.headers().context("failed to read CSV headers")?
        .iter().map(|s| s.trim().trim_start_matches('\u{feff}').to_string()).collect();
    let id_idx = headers.iter().position(|h| h == id_col)
        .ok_or_else(|| anyhow!("RDH file has no id column '{id_col}'"))?;
    let contests = parse_columns(&headers, year, offices)?;
    ensure!(!contests.is_empty(), "RDH file has no recognized statewide or US House contest columns");

    let mut geo_ids = Vec::new();
    let mut sums: Vec<[Vec<f64>; 3]> = vec![[Vec::new(), Vec::new(), Vec::new()]; contests.len()];
    let mut record = csv::StringRecord::new();
    while rdr.read_record(&mut record).context("failed to read CSV record")? {
        geo_ids.push(record.get(id_idx).unwrap_or("").trim().to_string());
        for (c, cols) in contests.values().enumerate() {
            let (mut dem, mut rep, mut total) = (0.0, 0.0, 0.0);
            for &(i, party) in cols {
                let v: f64 = record.get(i).unwrap_or("").trim().parse().unwrap_or(0.0);
                total += v;
                match party { Party::Dem => dem += v, Party::Rep => rep += v, Party::Other => {} }
            }
            sums[c][0].push(dem);
            sums[c][1].push(rep);
            sums[c][2].push(total);
        }
    }

    // Votes are stored as counts. Dem/Rep only for contests that have such a candidate.
    let mut data = BlockData::new(geo_ids);
    let round = |v: &Vec<f64>| v.iter().map(|x| x.round() as i32).collect::<Vec<i32>>();
    for ((contest, cols), [dem, rep, total]) in contests.iter().zip(&sums) {
        if cols.iter().any(|&(_, p)| p == Party::Dem) { data.add_int(format!("{contest}_Dem"), round(dem))? }
        if cols.iter().any(|&(_, p)| p == Party::Rep) { data.add_int(format!("{contest}_Rep"), round(rep))? }
        data.add_int(format!("{contest}_Total"), round(total))?;
    }
    Ok(data)
}

/// Contest → candidate columns `(header, party)`.
pub(crate) type Contests = BTreeMap<String, Vec<(String, Party)>>;

/// Read an RDH file reported for larger units (e.g. precincts) as candidate-level counts,
/// to be split to blocks before [`contests_from_candidates`]. Ids are kept as they are.
pub(crate) fn read_rdh_candidates(
    reader: &mut dyn Read,
    id_col: &str,
    year: Option<u16>,
    offices: &BTreeMap<String, String>,
) -> Result<(BlockData, Contests)> {
    let mut rdr = csv::ReaderBuilder::new().has_headers(true).from_reader(reader);
    let headers: Vec<String> = rdr.headers().context("failed to read CSV headers")?
        .iter().map(|s| s.trim().trim_start_matches('\u{feff}').to_string()).collect();
    let id_idx = headers.iter().position(|h| h == id_col)
        .ok_or_else(|| anyhow!("RDH file has no id column '{id_col}'"))?;
    let by_index = parse_columns(&headers, year, offices)?;
    ensure!(!by_index.is_empty(), "RDH file has no recognized statewide or US House contest columns");

    let cols: Vec<usize> = by_index.values().flatten().map(|&(i, _)| i).collect();
    let mut ids = Vec::new();
    let mut values: Vec<Vec<i32>> = vec![Vec::new(); cols.len()];
    let mut record = csv::StringRecord::new();
    while rdr.read_record(&mut record).context("failed to read CSV record")? {
        ids.push(record.get(id_idx).unwrap_or("").trim().to_string());
        for (k, &i) in cols.iter().enumerate() {
            let v: f64 = record.get(i).unwrap_or("").trim().parse().unwrap_or(0.0);
            values[k].push(v.round() as i32);
        }
    }
    let mut data = BlockData::new(ids);
    for (&i, vals) in cols.iter().zip(values) { data.add_int(headers[i].clone(), vals)? }
    let contests = by_index.into_iter()
        .map(|(c, cands)| (c, cands.into_iter().map(|(i, p)| (headers[i].clone(), p)).collect()))
        .collect();
    Ok((data, contests))
}

/// Sum candidate columns of block data into `E_<YY>_<OFFICE>_{Dem,Rep,Total}` series.
pub(crate) fn contests_from_candidates(blocks: &BlockData, contests: &Contests) -> Result<BlockData> {
    let mut data = BlockData::new(blocks.geo_ids().to_vec());
    let n = blocks.len();
    for (contest, cands) in contests {
        let mut sums = [vec![0i32; n], vec![0i32; n], vec![0i32; n]];
        for (name, party) in cands {
            let col = blocks.int_column(name)
                .ok_or_else(|| anyhow!("candidate column {name} was not split to integer counts"))?;
            for (b, &v) in col.iter().enumerate() {
                sums[2][b] += v;
                match party { Party::Dem => sums[0][b] += v, Party::Rep => sums[1][b] += v, Party::Other => {} }
            }
        }
        let [dem, rep, total] = sums;
        if cands.iter().any(|(_, p)| *p == Party::Dem) { data.add_int(format!("{contest}_Dem"), dem)? }
        if cands.iter().any(|(_, p)| *p == Party::Rep) { data.add_int(format!("{contest}_Rep"), rep)? }
        data.add_int(format!("{contest}_Total"), total)?;
    }
    Ok(data)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(hs: &[&str]) -> Vec<String> { hs.iter().map(|s| s.to_string()).collect() }
    fn parse(hs: &[&str], year: Option<u16>) -> Result<BTreeMap<String, Vec<(usize, Party)>>> {
        parse_columns(&headers(hs), year, &BTreeMap::new())
    }
    use Party::*;

    #[test]
    fn style_a_statewide_and_house() {
        let c = parse(&["GEOID20", "STATEFP", "PRECINCTID", "VAP_MOD",
            "G24PREDHAR", "G24PRERTRU", "G24PRELOLI", "G24USSDALL", "G24USSRCRU",
            "GCON02DFIL", "GCON02RCRE", "GCON03RSEL", "GSL002DWAS", "GSU06DALV", "GCCA7DMUL"], None).unwrap();
        assert_eq!(c, BTreeMap::from([
            ("E_24_PRES".to_string(), vec![(4, Dem), (5, Rep), (6, Other)]),
            ("E_24_SEN".to_string(), vec![(7, Dem), (8, Rep)]),
            ("E_24_CONG".to_string(), vec![(9, Dem), (10, Rep), (11, Rep)]),
        ]));
    }

    #[test]
    fn at_large_house_and_insurance() {
        let c = parse(&["G24INSDNAV", "G24INSRTAY", "GCONALDMCB", "GCONALRWHA"], None).unwrap();
        assert_eq!(c, BTreeMap::from([
            ("E_24_CONG".to_string(), vec![(2, Dem), (3, Rep)]),
            ("E_24_INS".to_string(), vec![(0, Dem), (1, Rep)]),
        ]));
    }

    #[test]
    fn style_b() {
        let c = parse(&["GEOID20", "PREDEM24", "PREREP24", "PRECON24", "USHDEM24", "WSADEM24"], None).unwrap();
        assert_eq!(c, BTreeMap::from([
            ("E_24_PRES".to_string(), vec![(1, Dem), (2, Rep), (3, Other)]),
            ("E_24_CONG".to_string(), vec![(4, Dem)]),
        ]));
    }

    #[test]
    fn house_only_needs_year() {
        assert!(parse(&["GEOID20", "GCON01DLAN"], None).is_err());
        let c = parse(&["GEOID20", "GCON01DLAN"], Some(2024)).unwrap();
        assert_eq!(c, BTreeMap::from([("E_24_CONG".to_string(), vec![(1, Dem)])]));
    }

    #[test]
    fn mixed_years() {
        let c = parse(&["G22GOVDABC", "G24PREDHAR"], None).unwrap();
        assert_eq!(c.keys().cloned().collect::<Vec<_>>(), vec!["E_22_GOV", "E_24_PRES"]);
        assert!(parse(&["G22GOVDABC", "G24PREDHAR", "GCON01DLAN"], None).is_err());
    }

    #[test]
    fn extra_offices() {
        let offices = BTreeMap::from([("JUS".to_string(), "SCJ".to_string())]);
        let c = parse_columns(&headers(&["G24JUSDDON"]), None, &offices).unwrap();
        assert_eq!(c, BTreeMap::from([("E_24_SCJ".to_string(), vec![(0, Dem)])]));
    }

    #[test]
    fn read_sums_candidates() {
        let csv = "GEOID20,PRECINCTID,G24PREDHAR,G24PRERTRU,G24PRELOLI,GCON01DAAA,GCON02RBBB\n\
                   010010201001000,P1,10.4,5,1,3,4\n010010201001001,P2,,2.6,0,0,1\n";
        let data = read_rdh_block_csv(&mut csv.as_bytes(), "GEOID20", None, &BTreeMap::new()).unwrap();
        assert_eq!(data.series_names(), vec![
            "E_24_CONG_Dem", "E_24_CONG_Rep", "E_24_CONG_Total",
            "E_24_PRES_Dem", "E_24_PRES_Rep", "E_24_PRES_Total",
        ]);
        let col = |name: &str| data.int_column(name).unwrap().to_vec();
        assert_eq!(col("E_24_PRES_Dem"), vec![10, 0]);
        assert_eq!(col("E_24_PRES_Rep"), vec![5, 3]);
        assert_eq!(col("E_24_PRES_Total"), vec![16, 3]);
        assert_eq!(col("E_24_CONG_Total"), vec![7, 1]);
    }

    #[test]
    fn candidates_then_contests() {
        let csv = "UNIQUE_ID,County,G26USSDCOO,G26USSRKAT,G26USSLXYZ,GCONALDMCB\nKent-:-1,Kent,10,5,1,9\n";
        let (units, contests) = read_rdh_candidates(&mut csv.as_bytes(), "UNIQUE_ID", None, &BTreeMap::new()).unwrap();
        assert_eq!(units.geo_ids(), &["Kent-:-1".to_string()]);
        assert_eq!(units.series_names().len(), 4);
        let data = contests_from_candidates(&units, &contests).unwrap();
        let col = |name: &str| data.int_column(name).unwrap().to_vec();
        assert_eq!(col("E_26_SEN_Dem"), vec![10]);
        assert_eq!(col("E_26_SEN_Rep"), vec![5]);
        assert_eq!(col("E_26_SEN_Total"), vec![16]);
        assert_eq!(col("E_26_CONG_Dem"), vec![9]);
        assert!(data.int_column("E_26_CONG_Rep").is_none());
    }
}
