//! GeoJSON geometry objects (RFC 7946), checked without changing them.
//!
//! The geometry travels as the JSON object it was, in a `json` column: coordinates keep every
//! digit they were written with, and foreign members survive a round trip. Turning it into WKB
//! would round coordinates to doubles and need a geometry type Elver does not have; a connector
//! whose system stores WKB, like GeoParquet, can convert at its own edge.
//!
//! What is checked is the shape: the type, that `coordinates` nest as that type says, and that a
//! position is at least two numbers. Ring closure, winding order and longitude/latitude ranges
//! are not checked, as much real data breaks them and no value is changed by passing it on.

use elver_files::escape::unescape;
use elver_files::json::parse::{Broken, Kind, Parser};

pub const TYPES: [&str; 7] = [
    "Point",
    "MultiPoint",
    "LineString",
    "MultiLineString",
    "Polygon",
    "MultiPolygon",
    "GeometryCollection",
];

pub fn is_geometry_type(name: &str) -> bool {
    TYPES.contains(&name)
}

/// How deeply `coordinates` nest for a type: a Point is one position, a Polygon is lists of
/// rings of positions. `None` for a collection, which holds geometries instead.
fn levels(ty: &str) -> Option<u32> {
    Some(match ty {
        "Point" => 0,
        "MultiPoint" | "LineString" => 1,
        "MultiLineString" | "Polygon" => 2,
        "MultiPolygon" => 3,
        _ => return None,
    })
}

type Found<T> = Result<T, String>;

fn broken(why: Broken) -> String {
    match why {
        Broken::Unfinished => "the geometry ends in the middle of a value".into(),
        Broken::Wrong(why) => why.into(),
    }
}

/// One member of an object: its name, and where its value is. The parser is left after the value.
fn member(p: &mut Parser) -> Found<(String, usize, usize, Kind)> {
    let key = p.key().map_err(broken)?;
    let raw = &p.buf[key.start as usize..key.end as usize];
    let mut name = vec![];
    unescape(raw, &mut name).map_err(|why| why.to_string())?;
    let name = String::from_utf8(name).map_err(|_| "a key is not valid UTF-8".to_string())?;
    let value = p.value().map_err(broken)?;
    Ok((name, value.start as usize, value.end as usize, value.kind))
}

/// After a value in an object: is there another member?
fn another(p: &mut Parser) -> Found<bool> {
    p.space();
    match p.buf.get(p.pos) {
        Some(b',') => {
            p.pos += 1;
            p.space();
            Ok(true)
        }
        Some(b'}') => {
            p.pos += 1;
            Ok(false)
        }
        _ => Err("a comma or a closing } is expected".into()),
    }
}

/// The text of a string value, without its quotes.
fn text(buf: &[u8], start: usize, end: usize) -> Found<String> {
    let mut out = vec![];
    unescape(&buf[start..end], &mut out).map_err(|why| why.to_string())?;
    String::from_utf8(out).map_err(|_| "text is not valid UTF-8".to_string())
}

/// `coordinates` at `levels` of nesting. An empty list is an empty geometry, at any level.
fn coordinates(p: &mut Parser, ty: &str, levels: u32) -> Found<()> {
    p.space();
    if p.buf.get(p.pos) != Some(&b'[') {
        return Err(format!("the coordinates of a {ty} are not a list"));
    }
    p.pos += 1;
    p.space();
    if p.buf.get(p.pos) == Some(&b']') {
        p.pos += 1;
        return Ok(());
    }
    let mut count = 0;
    loop {
        count += 1;
        if levels == 0 {
            // A position: numbers only, at least two of them.
            let value = p.value().map_err(broken)?;
            if value.kind != Kind::Number {
                return Err(format!("a position of a {ty} holds something that is not a number"));
            }
        } else {
            coordinates(p, ty, levels - 1)?;
        }
        p.space();
        match p.buf.get(p.pos) {
            Some(b',') => {
                p.pos += 1;
                p.space();
            }
            Some(b']') => {
                p.pos += 1;
                break;
            }
            _ => return Err("a comma or a closing ] is expected in coordinates".into()),
        }
    }
    // The smallest shapes RFC 7946 allows, where the list is not empty.
    let least = match (ty, levels) {
        (_, 0) => 2,            // a position has longitude and latitude
        ("LineString", 1) => 2, // a line has two ends
        ("Polygon", 1) => 4,    // a ring closes on itself
        _ => 1,
    };
    if count < least {
        let what = match levels {
            0 => "a position needs at least two numbers",
            1 if ty == "LineString" => "a LineString needs at least two positions",
            _ => "a ring of a Polygon needs at least four positions",
        };
        return Err(what.into());
    }
    Ok(())
}

/// The geometries of a collection, each checked in turn.
fn geometries(p: &mut Parser, depth: u32) -> Found<()> {
    p.space();
    if p.buf.get(p.pos) != Some(&b'[') {
        return Err("the geometries of a GeometryCollection are not a list".into());
    }
    p.pos += 1;
    p.space();
    if p.buf.get(p.pos) == Some(&b']') {
        p.pos += 1;
        return Ok(());
    }
    loop {
        p.space();
        let start = p.pos;
        let value = p.value().map_err(broken)?;
        if value.kind != Kind::Nested || p.buf[start] != b'{' {
            return Err("a GeometryCollection holds something that is not a geometry".into());
        }
        check_at(&p.buf[start..p.pos], depth + 1)?;
        p.space();
        match p.buf.get(p.pos) {
            Some(b',') => {
                p.pos += 1;
            }
            Some(b']') => {
                p.pos += 1;
                return Ok(());
            }
            _ => return Err("a comma or a closing ] is expected in geometries".into()),
        }
    }
}

fn check_at(buf: &[u8], depth: u32) -> Found<()> {
    if depth > 32 {
        return Err("geometries nested more than 32 deep".into());
    }
    let mut p = Parser { buf, pos: 0 };
    p.space();
    if p.buf.get(p.pos) != Some(&b'{') {
        return Err("a geometry is not an object".into());
    }
    p.pos += 1;
    p.space();
    let (mut ty, mut coords, mut members) = (None, None, None);
    if p.buf.get(p.pos) == Some(&b'}') {
        p.pos += 1;
    } else {
        loop {
            let (name, start, end, kind) = member(&mut p)?;
            let slot = match name.as_str() {
                "type" => &mut ty,
                "coordinates" => &mut coords,
                "geometries" => &mut members,
                // `bbox` and foreign members are kept as they are.
                _ => {
                    if !another(&mut p)? {
                        break;
                    }
                    continue;
                }
            };
            if slot.replace((start, end, kind)).is_some() {
                return Err(format!("the key {name:?} is there twice in a geometry"));
            }
            if !another(&mut p)? {
                break;
            }
        }
    }
    p.space();
    if p.pos != buf.len() {
        return Err("something follows the geometry".into());
    }
    let (start, end, kind) = ty.ok_or("a geometry has no \"type\"")?;
    if !matches!(kind, Kind::Text { .. }) {
        return Err("the \"type\" of a geometry is not text".into());
    }
    let ty = text(buf, start, end)?;
    if !is_geometry_type(&ty) {
        return Err(format!("{ty:?} is not a GeoJSON geometry type"));
    }
    match levels(&ty) {
        Some(levels) => {
            let (start, end, _) = coords.ok_or_else(|| format!("a {ty} has no \"coordinates\""))?;
            let mut p = Parser { buf: &buf[start..end], pos: 0 };
            coordinates(&mut p, &ty, levels)?;
            p.space();
            if p.pos != end - start {
                return Err("something follows the coordinates".into());
            }
        }
        None => {
            let (start, end, _) = members.ok_or("a GeometryCollection has no \"geometries\"")?;
            let mut p = Parser { buf: &buf[start..end], pos: 0 };
            geometries(&mut p, depth)?;
            p.space();
            if p.pos != end - start {
                return Err("something follows the geometries".into());
            }
        }
    }
    Ok(())
}

/// Is this one GeoJSON geometry object, and nothing else?
pub fn check(buf: &[u8]) -> Result<(), String> {
    check_at(buf, 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn geometries_are_checked_by_shape() {
        for good in [
            r#"{"type":"Point","coordinates":[1.5,-2]}"#,
            r#"{"type":"Point","coordinates":[1,2,3,4]}"#,
            r#"{"type":"Point","coordinates":[]}"#,
            r#"{"coordinates":[[0,0],[1,1]],"type":"LineString","bbox":[0,0,1,1],"x":1}"#,
            r#"{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,0]],[]]}"#,
            r#"{"type":"MultiPolygon","coordinates":[[[[0,0],[1,0],[1,1],[0,0]]]]}"#,
            r#"{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[0,0]}]}"#,
            r#"{"type":"GeometryCollection","geometries":[]}"#,
            // Not closed, not wound as RFC 7946 asks: passed on as written.
            r#"{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[2,2]]]}"#,
            r#"{"type":"Point","coordinates":[123456789.123456789,1e-400]}"#,
        ] {
            assert_eq!(check(good.as_bytes()), Ok(()), "{good}");
        }
        for (bad, why) in [
            ("null", "not an object"),
            ("[]", "not an object"),
            (r#"{"coordinates":[0,0]}"#, "no \"type\""),
            (r#"{"type":7,"coordinates":[0,0]}"#, "not text"),
            (r#"{"type":"Circle","coordinates":[0,0]}"#, "not a GeoJSON geometry type"),
            (r#"{"type":"Feature","geometry":null,"properties":{}}"#, "not a GeoJSON"),
            (r#"{"type":"Point"}"#, "no \"coordinates\""),
            (r#"{"type":"Point","coordinates":0}"#, "not a list"),
            (r#"{"type":"Point","coordinates":[0]}"#, "at least two numbers"),
            (r#"{"type":"Point","coordinates":[0,"1"]}"#, "not a number"),
            (r#"{"type":"LineString","coordinates":[[0,0]]}"#, "at least two positions"),
            (r#"{"type":"Polygon","coordinates":[[[0,0],[1,0],[0,0]]]}"#, "at least four"),
            (r#"{"type":"MultiPoint","coordinates":[0,0]}"#, "not a list"),
            (r#"{"type":"GeometryCollection"}"#, "no \"geometries\""),
            (r#"{"type":"GeometryCollection","geometries":[null]}"#, "not a geometry"),
            (r#"{"type":"Point","type":"Point","coordinates":[0,0]}"#, "twice"),
            (r#"{"type":"Point","coordinates":[0,0]} x"#, "something follows"),
        ] {
            let e = check(bad.as_bytes()).unwrap_err();
            assert!(e.contains(why), "{bad}: {e}");
        }
        let deep = format!(
            "{}{{\"type\":\"Point\",\"coordinates\":[0,0]}}{}",
            "{\"type\":\"GeometryCollection\",\"geometries\":[".repeat(40),
            "]}".repeat(40)
        );
        assert!(check(deep.as_bytes()).unwrap_err().contains("32 deep"));
    }
}
