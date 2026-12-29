//! GeoParquet metadata: the `geo` key in a file's key-value metadata, and the WKB geometries it
//! describes. Geometries themselves stay `binary`; this only writes the metadata, so other programs
//! know which column holds them and where they are.
//!
//! WKB is parsed by hand. All that is needed is the type of each geometry and the box around its
//! coordinates, and a dependency for that would be heavier than the parser.

use serde_json::{json, Map, Value};

/// The metadata version written.
pub const VERSION: &str = "1.1.0";

/// What the sink is told: which column holds WKB geometries, and in which coordinate system.
#[derive(Debug, Clone)]
pub struct Geometry {
    pub column: String,
    /// PROJJSON, as the user gave it. Without one, GeoParquet means OGC:CRS84 (longitude,
    /// latitude), and the metadata says nothing.
    pub crs: Option<Value>,
}

/// The geometries seen so far in one file: their types, and the box around them.
#[derive(Debug, Default)]
pub struct Seen {
    types: Vec<String>,
    /// Whether any has measures. The metadata has no names for those.
    measured: bool,
    /// `[min x, min y, max x, max y]`, if any geometry had a coordinate that is a number.
    bbox: Option<[f64; 4]>,
    /// `[min z, max z]`, if any coordinate had a height that is a number.
    z: Option<[f64; 2]>,
}

impl Seen {
    /// One value of the geometry column. It must be a whole WKB geometry and nothing else.
    pub fn add(&mut self, wkb: &[u8]) -> Result<(), String> {
        let mut reader = Reader { bytes: wkb, at: 0 };
        let name = reader.geometry(0, self)?;
        if reader.at != wkb.len() {
            return Err("bytes follow the geometry".into());
        }
        self.kind(name);
        Ok(())
    }

    fn kind(&mut self, name: String) {
        if !self.types.contains(&name) {
            self.types.push(name);
        }
    }

    /// What another lane has seen.
    pub fn merge(&mut self, other: Seen) {
        other.types.into_iter().for_each(|name| self.kind(name));
        self.measured |= other.measured;
        if let Some([min_x, min_y, max_x, max_y]) = other.bbox {
            self.coordinate(min_x, min_y, other.z.map(|z| z[0]));
            self.coordinate(max_x, max_y, other.z.map(|z| z[1]));
        }
    }

    fn coordinate(&mut self, x: f64, y: f64, z: Option<f64>) {
        // An empty point is a point of NaNs. It has no place, so it does not widen the box.
        if x.is_nan() || y.is_nan() {
            return;
        }
        let bbox = self.bbox.get_or_insert([x, y, x, y]);
        bbox[0] = bbox[0].min(x);
        bbox[1] = bbox[1].min(y);
        bbox[2] = bbox[2].max(x);
        bbox[3] = bbox[3].max(y);
        if let Some(z) = z.filter(|z| !z.is_nan()) {
            let held = self.z.get_or_insert([z, z]);
            held[0] = held[0].min(z);
            held[1] = held[1].max(z);
        }
    }

    /// The `geo` metadata for a file whose geometries these are.
    pub fn metadata(&self, geometry: &Geometry) -> Value {
        let mut column = Map::new();
        column.insert("encoding".into(), json!("WKB"));
        // An empty list says that the types are not known.
        let types: &[String] = if self.measured { &[] } else { &self.types };
        column.insert("geometry_types".into(), json!(types));
        if let Some(crs) = &geometry.crs {
            column.insert("crs".into(), crs.clone());
        }
        if let Some([min_x, min_y, max_x, max_y]) = self.bbox {
            let bbox = match self.z {
                Some([min_z, max_z]) => json!([min_x, min_y, min_z, max_x, max_y, max_z]),
                None => json!([min_x, min_y, max_x, max_y]),
            };
            column.insert("bbox".into(), bbox);
        }
        json!({
            "version": VERSION,
            "primary_column": geometry.column,
            "columns": { &geometry.column: column },
        })
    }
}

/// One WKB geometry being read. Each geometry, and each part of a collection, says its own byte
/// order and type.
struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

const NAMES: [&str; 7] = [
    "Point",
    "LineString",
    "Polygon",
    "MultiPoint",
    "MultiLineString",
    "MultiPolygon",
    "GeometryCollection",
];

impl Reader<'_> {
    fn take(&mut self, n: usize) -> Result<&[u8], String> {
        let held = self.bytes.get(self.at..self.at + n).ok_or("the geometry ends early")?;
        self.at += n;
        Ok(held)
    }

    fn u32(&mut self, little: bool) -> Result<u32, String> {
        let bytes: [u8; 4] = self.take(4)?.try_into().unwrap();
        Ok(if little { u32::from_le_bytes(bytes) } else { u32::from_be_bytes(bytes) })
    }

    fn f64(&mut self, little: bool) -> Result<f64, String> {
        let bytes: [u8; 8] = self.take(8)?.try_into().unwrap();
        let value = if little { f64::from_le_bytes(bytes) } else { f64::from_be_bytes(bytes) };
        if value.is_infinite() {
            return Err("a coordinate is infinite".into());
        }
        Ok(value)
    }

    /// Reads one geometry, notes its coordinates in `seen`, and says its GeoParquet type name,
    /// like `Point` or `Polygon Z`.
    fn geometry(&mut self, depth: usize, seen: &mut Seen) -> Result<String, String> {
        if depth > 64 {
            return Err("geometries are nested too deeply".into());
        }
        let little = match self.take(1)?[0] {
            0 => false,
            1 => true,
            _ => return Err("the byte order is neither 0 nor 1".into()),
        };
        let code = self.u32(little)?;
        // EWKB puts flags above the type, and may add a coordinate system that `crs` contradicts.
        if code & 0xe000_0000 != 0 {
            return Err("it is EWKB, and GeoParquet holds ISO WKB, which PostGIS gives with \
                        ST_AsBinary"
                .into());
        }
        // ISO WKB adds 1000 for Z, 2000 for M and 3000 for both.
        let (kind, z, m) = (code % 1000, matches!(code / 1000, 1 | 3), code >= 2000);
        let name = NAMES.get(kind.wrapping_sub(1) as usize).filter(|_| code < 4000);
        let name = name.ok_or_else(|| format!("geometry type {code} is not one WKB has"))?;
        seen.measured |= m;
        let dims = 2 + usize::from(z) + usize::from(m);
        match kind {
            1 => self.coordinate(little, dims, z, seen)?,
            2 => self.coordinates(little, dims, z, seen)?,
            3 => {
                for _ in 0..self.count(little)? {
                    self.coordinates(little, dims, z, seen)?;
                }
            }
            _ => {
                for _ in 0..self.count(little)? {
                    self.geometry(depth + 1, seen)?;
                }
            }
        }
        Ok(format!("{name}{}", if z { " Z" } else { "" }))
    }

    fn count(&mut self, little: bool) -> Result<u32, String> {
        self.u32(little)
    }

    fn coordinate(
        &mut self,
        little: bool,
        dims: usize,
        z: bool,
        seen: &mut Seen,
    ) -> Result<(), String> {
        let mut held = [0.0; 4];
        for value in &mut held[..dims] {
            *value = self.f64(little)?;
        }
        seen.coordinate(held[0], held[1], z.then_some(held[2]));
        Ok(())
    }

    fn coordinates(
        &mut self,
        little: bool,
        dims: usize,
        z: bool,
        seen: &mut Seen,
    ) -> Result<(), String> {
        let count = self.count(little)? as u64;
        // Said plainly here, rather than by running out of bytes one coordinate at a time.
        if count * dims as u64 * 8 > (self.bytes.len() - self.at) as u64 {
            return Err("the geometry ends early".into());
        }
        for _ in 0..count {
            self.coordinate(little, dims, z, seen)?;
        }
        Ok(())
    }
}

/// The `geo` metadata of several parts of one file, as one: the types and the box of all of
/// them. Parts of a load were written with the same settings, so they agree on the rest. If they
/// do not, the first one's metadata is kept as it is.
pub fn joined(parts: &[Value]) -> Option<Value> {
    let mut held = parts.first()?.clone();
    let primary = held.get("primary_column")?.as_str()?.to_string();
    let mut types: Vec<Value> = vec![];
    let (mut bbox, mut unknown) = (None::<Vec<f64>>, false);
    for part in parts {
        if part.get("primary_column").and_then(Value::as_str) != Some(&primary) {
            return Some(held);
        }
        let Some(column) = part.pointer(&format!("/columns/{}", escape(&primary))) else {
            return Some(held);
        };
        if let Some(names) = column.get("geometry_types").and_then(Value::as_array) {
            // A part without types and without a box has no geometries.
            unknown |= names.is_empty() && column.get("bbox").is_some();
            for name in names {
                if !types.contains(name) {
                    types.push(name.clone());
                }
            }
        }
        if let Some(box_) = column.get("bbox").and_then(Value::as_array) {
            let box_: Vec<f64> = box_.iter().filter_map(Value::as_f64).collect();
            bbox = Some(match bbox {
                None => box_,
                Some(held) if held.len() == box_.len() => {
                    let half = held.len() / 2;
                    (0..held.len())
                        .map(|i| if i < half { held[i].min(box_[i]) } else { held[i].max(box_[i]) })
                        .collect()
                }
                // One part has heights and another has not. The wider statement is the flat box.
                Some(held) => {
                    let flat = |b: &[f64]| {
                        if b.len() == 6 {
                            vec![b[0], b[1], b[3], b[4]]
                        } else {
                            b.to_vec()
                        }
                    };
                    let (held, box_) = (flat(&held), flat(&box_));
                    vec![
                        held[0].min(box_[0]),
                        held[1].min(box_[1]),
                        held[2].max(box_[2]),
                        held[3].max(box_[3]),
                    ]
                }
            });
        }
    }
    let column = held.pointer_mut(&format!("/columns/{}", escape(&primary)))?;
    column["geometry_types"] = if unknown { json!([]) } else { json!(types) };
    match bbox {
        Some(bbox) => column["bbox"] = json!(bbox),
        None => {
            column.as_object_mut().map(|column| column.remove("bbox"));
        }
    }
    Some(held)
}

/// A column name as one step of a JSON pointer.
fn escape(name: &str) -> String {
    name.replace('~', "~0").replace('/', "~1")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wkb(kind: u32, body: &[u8]) -> Vec<u8> {
        let mut held = vec![1];
        held.extend(kind.to_le_bytes());
        held.extend(body);
        held
    }

    fn coords(held: &[(f64, f64)]) -> Vec<u8> {
        let mut out = (held.len() as u32).to_le_bytes().to_vec();
        for (x, y) in held {
            out.extend(x.to_le_bytes());
            out.extend(y.to_le_bytes());
        }
        out
    }

    fn point(x: f64, y: f64) -> Vec<u8> {
        let mut body = x.to_le_bytes().to_vec();
        body.extend(y.to_le_bytes());
        wkb(1, &body)
    }

    fn seen(values: &[Vec<u8>]) -> Seen {
        let mut seen = Seen::default();
        values.iter().for_each(|v| seen.add(v).unwrap());
        seen
    }

    #[test]
    fn points_and_the_box_around_them() {
        let seen = seen(&[point(1.5, 52.0), point(-0.12, 51.5), point(f64::NAN, f64::NAN)]);
        let geometry = Geometry { column: "geometry".into(), crs: None };
        assert_eq!(
            seen.metadata(&geometry),
            json!({
                "version": "1.1.0",
                "primary_column": "geometry",
                "columns": {"geometry": {
                    "encoding": "WKB",
                    "geometry_types": ["Point"],
                    "bbox": [-0.12, 51.5, 1.5, 52.0],
                }},
            })
        );
    }

    #[test]
    fn every_kind_and_dimension() {
        let line = wkb(2, &coords(&[(0.0, 0.0), (3.0, 4.0)]));
        let ring = coords(&[(0.0, 0.0), (1.0, 0.0), (0.0, 0.0)]);
        let polygon = wkb(3, &[1u32.to_le_bytes().as_slice(), &ring].concat());
        let multi =
            wkb(4, &[2u32.to_le_bytes().as_slice(), &point(5.0, 5.0), &point(6.0, 6.0)].concat());
        // A point with a height.
        let mut body = vec![];
        [1.0f64, 2.0, 30.0].iter().for_each(|v| body.extend(v.to_le_bytes()));
        let high = wkb(1001, &body);
        // Big-endian, as some programs write it.
        let mut big = vec![0];
        big.extend(1u32.to_be_bytes());
        big.extend(10.0f64.to_be_bytes());
        big.extend((-1.0f64).to_be_bytes());
        let seen = seen(&[line, polygon, multi, high, big]);
        let geometry = Geometry { column: "g".into(), crs: Some(json!({"type": "GeographicCRS"})) };
        let held = seen.metadata(&geometry);
        let column = &held["columns"]["g"];
        assert_eq!(
            column["geometry_types"],
            json!(["LineString", "Polygon", "MultiPoint", "Point Z", "Point"])
        );
        assert_eq!(column["bbox"], json!([0.0, -1.0, 30.0, 10.0, 6.0, 30.0]));
        assert_eq!(column["crs"], json!({"type": "GeographicCRS"}));
    }

    #[test]
    fn measures_have_no_type_name() {
        let numbers = |held: &[f64]| held.iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<u8>>();
        let geometry = Geometry { column: "g".into(), crs: None };
        let column = |seen: &Seen| seen.metadata(&geometry)["columns"]["g"].clone();
        let mut all = seen(&[point(0.0, 0.0)]);
        all.merge(seen(&[wkb(3001, &numbers(&[7.0, 8.0, 9.0, 100.0]))]));
        assert_eq!(column(&all)["geometry_types"], json!([]));
        assert_eq!(column(&all)["bbox"], json!([0.0, 0.0, 9.0, 7.0, 8.0, 9.0]));
        // A measure is not a height.
        let flat = seen(&[wkb(2001, &numbers(&[7.0, 8.0, 9.0]))]);
        assert_eq!(column(&flat)["bbox"], json!([7.0, 8.0, 7.0, 8.0]));
        // Nor are the types known of a file that has such a part, unlike one of only nulls.
        let points = seen(&[point(0.0, 0.0)]).metadata(&geometry);
        let types =
            |parts: &[Value]| joined(parts).unwrap()["columns"]["g"]["geometry_types"].clone();
        assert_eq!(types(&[points.clone(), flat.metadata(&geometry)]), json!([]));
        assert_eq!(types(&[points, Seen::default().metadata(&geometry)]), json!(["Point"]));
    }

    #[test]
    fn garbage_is_refused() {
        let cases: Vec<Vec<u8>> = vec![
            vec![],
            vec![2, 1, 0, 0, 0],
            point(1.0, 2.0)[..10].to_vec(),
            [point(1.0, 2.0), vec![0]].concat(),
            wkb(8, &[]),
            wkb(4001, &point(1.0, 2.0)[5..]),
            wkb(1 | 0x2000_0000, &[&4326u32.to_le_bytes(), &point(1.0, 2.0)[5..]].concat()),
            wkb(2, &u32::MAX.to_le_bytes()),
            point(f64::INFINITY, 0.0),
        ];
        for case in cases {
            assert!(Seen::default().add(&case).is_err(), "{case:?}");
        }
        // Collections nested past any honest depth.
        let mut deep = point(0.0, 0.0);
        for _ in 0..100 {
            deep = wkb(7, &[1u32.to_le_bytes().as_slice(), &deep].concat());
        }
        assert!(Seen::default().add(&deep).is_err());
    }

    #[test]
    fn parts_join_into_one_box() {
        let part = |types: Value, bbox: Value| {
            json!({"version": "1.1.0", "primary_column": "geometry", "columns":
                {"geometry": {"encoding": "WKB", "geometry_types": types, "bbox": bbox}}})
        };
        let held = joined(&[
            part(json!(["Point"]), json!([0.0, 0.0, 1.0, 1.0])),
            part(json!(["Polygon", "Point"]), json!([-2.0, 0.5, 0.5, 3.0])),
        ])
        .unwrap();
        let column = &held["columns"]["geometry"];
        assert_eq!(column["geometry_types"], json!(["Point", "Polygon"]));
        assert_eq!(column["bbox"], json!([-2.0, 0.0, 1.0, 3.0]));
    }
}
