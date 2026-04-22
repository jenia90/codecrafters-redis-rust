pub mod resp;
pub mod store;

pub fn range_from_end<T: Clone>(s: &Vec<T>, start: isize, stop: isize) -> Option<Vec<T>> {
    let len = s.len() as isize;

    let start = if start < 0 {
        (len + start).max(0)
    } else {
        start
    };
    let stop = (if stop < 0 { len + stop } else { stop }).min(len - 1);

    if stop < 0 || start > stop {
        return Some(vec![]);
    }

    Some(s[start as usize..=stop as usize].iter().cloned().collect())
}
