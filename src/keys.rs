//! Отображение S3-ключей в пути на файловой системе.
//!
//! В S3 одновременно могут существовать ключи `a` и `a/b`, а в файловой системе
//! файл и каталог с одним именем — нет. Поэтому каталогам добавляется суффикс
//! `~d`, а `~` в самих именах экранируется, так что имя файла на `~d` не
//! заканчивается никогда. Пустой сегмент (ключи вида `dir/`) — файл `~`.

const DIR_SUFFIX: &str = "~d";
/// Ограничение файловой системы на длину имени в байтах.
const NAME_MAX: usize = 255;

#[derive(Debug, PartialEq, Eq)]
pub struct KeyTooLong;

fn encode_segment(segment: &str) -> String {
    match segment {
        "" => "~".to_owned(),
        "." => "~2E".to_owned(),
        ".." => "~2E~2E".to_owned(),
        _ => {
            let mut out = String::with_capacity(segment.len());
            for c in segment.chars() {
                if c == '~' || c.is_ascii_control() {
                    out.push_str(&format!("~{:02X}", u32::from(c)));
                } else {
                    out.push(c);
                }
            }
            out
        }
    }
}

fn decode_segment(name: &str) -> Option<String> {
    if name == "~" {
        return Some(String::new());
    }
    let mut parts = name.split('~');
    let mut out = parts.next()?.to_owned();
    for part in parts {
        let code = u8::from_str_radix(part.get(..2)?, 16).ok()?;
        out.push(char::from(code));
        out.push_str(&part[2..]);
    }
    Some(out)
}

pub fn encode_dir(segment: &str) -> Result<String, KeyTooLong> {
    let name = encode_segment(segment) + DIR_SUFFIX;
    if name.len() > NAME_MAX {
        Err(KeyTooLong)
    } else {
        Ok(name)
    }
}

/// Относительный путь объекта внутри бакета.
pub fn encode_key(key: &str) -> Result<String, KeyTooLong> {
    let mut segments: Vec<&str> = key.split('/').collect();
    let leaf = encode_segment(segments.pop().unwrap_or_default());
    if leaf.len() > NAME_MAX {
        return Err(KeyTooLong);
    }
    let mut path = String::new();
    for segment in segments {
        path.push_str(&encode_dir(segment)?);
        path.push('/');
    }
    path.push_str(&leaf);
    Ok(path)
}

/// Обратное преобразование имени из каталога: (часть ключа, это каталог).
/// `None` — имя, которое сервис не создавал и прочитать не может.
pub fn decode_name(name: &str, is_dir: bool) -> Option<(String, bool)> {
    if is_dir {
        let segment = decode_segment(name.strip_suffix(DIR_SUFFIX)?)?;
        Some((segment + "/", true))
    } else {
        Some((decode_segment(name)?, false))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_and_prefix_with_the_same_name_do_not_collide() {
        assert_eq!(encode_key("a").unwrap(), "a");
        assert_eq!(encode_key("a/b").unwrap(), "a~d/b");
        assert_eq!(encode_key("a~d").unwrap(), "a~7Ed");
    }

    #[test]
    fn traversal_and_empty_segments_are_escaped() {
        assert_eq!(encode_key("../x").unwrap(), "~2E~2E~d/x");
        assert_eq!(encode_key("/etc//.").unwrap(), "~~d/etc~d/~~d/~2E");
        assert_eq!(encode_key("dir/").unwrap(), "dir~d/~");
    }

    #[test]
    fn names_round_trip() {
        for segment in ["", ".", "..", "plain", "a~b~", "tab\there", "привет %+ .tar.gz"] {
            let file = encode_segment(segment);
            assert_eq!(decode_name(&file, false), Some((segment.to_owned(), false)));
            let dir = encode_dir(segment).unwrap();
            assert_eq!(decode_name(&dir, true), Some((format!("{segment}/"), true)));
        }
        assert_eq!(decode_name("foreign-dir", true), None);
    }

    #[test]
    fn overlong_segment_is_rejected() {
        assert_eq!(encode_key(&"x".repeat(256)), Err(KeyTooLong));
        assert_eq!(encode_key(&format!("{}/a", "x".repeat(254))), Err(KeyTooLong));
        assert!(encode_key(&"x".repeat(255)).is_ok());
    }
}
