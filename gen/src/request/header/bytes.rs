pub(super) fn folded(
    chunk: &proc_macro2::Ident,
    bytes: &[u8],
    base: usize,
) -> proc_macro2::TokenStream {
    let mut checks = Vec::new();
    if bytes.len() > 8 {
        let mut offset = 0usize;
        while offset + 8 < bytes.len() {
            checks.push(chunk_check::<8>(chunk, bytes, offset, base));
            offset += 8;
        }
        let tail = bytes.len() - 8;
        checks.push(chunk_check::<8>(chunk, bytes, tail, base));
    } else {
        let mut offset = 0usize;
        while offset + 8 <= bytes.len() {
            checks.push(chunk_check::<8>(chunk, bytes, offset, base));
            offset += 8;
        }
        if offset + 4 <= bytes.len() {
            checks.push(chunk_check::<4>(chunk, bytes, offset, base));
            offset += 4;
        }
        if offset + 2 <= bytes.len() {
            checks.push(chunk_check::<2>(chunk, bytes, offset, base));
            offset += 2;
        }
        if offset < bytes.len() {
            let byte = bytes[offset];
            let index = base + offset;
            if byte.is_ascii_lowercase() {
                checks.push(quote::quote! { ((#chunk[#index] | 0x20) == #byte) });
            } else {
                checks.push(quote::quote! { #chunk[#index] == #byte });
            }
        }
    }
    quote::quote! { true #( && #checks )* }
}

fn chunk_check<const N: usize>(
    chunk: &proc_macro2::Ident,
    bytes: &[u8],
    offset: usize,
    base: usize,
) -> proc_macro2::TokenStream {
    const { assert!(N == 2 || N == 4 || N == 8) };
    let c = &bytes[offset..offset + N];
    let start = base + offset;
    let indices = start..start + N;
    let read = if N == 8 {
        quote::quote! { ::core::primitive::u64::from_le_bytes([#(#chunk[#indices]),*]) }
    } else if N == 4 {
        quote::quote! { ::core::primitive::u32::from_le_bytes([#(#chunk[#indices]),*]) }
    } else {
        quote::quote! { ::core::primitive::u16::from_le_bytes([#(#chunk[#indices]),*]) }
    };
    let word = word(c);
    let mask = c.iter().enumerate().fold(0u64, |mask, (idx, byte)| {
        if byte.is_ascii_lowercase() {
            mask | (0x20u64 << (idx * 8))
        } else {
            mask
        }
    });
    quote::quote! { ((#read as ::core::primitive::u64) | #mask) == #word }
}

fn word(bytes: &[u8]) -> u64 {
    bytes.iter().enumerate().fold(0u64, |word, (idx, byte)| {
        word | (u64::from(*byte) << (idx * 8))
    })
}
