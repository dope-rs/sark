/// the letters in front that are of this set, and the rest
pub(crate) fn run<const SET: u128>(text: &[u8]) -> (&[u8], &[u8]) {
    use o3::data::bytes::scan::Class;
    let mut rest = text;
    if let Some((word, more)) = text.split_first_chunk() {
        if let Some(stop) = Class::<SET, true>::stops(word).first() {
            return text.split_at(stop.get());
        }
        rest = more;
    }
    let rest = Class::<SET, true>::cut(rest).1;
    text.split_at(text.len() - rest.len())
}
