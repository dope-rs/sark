use crate::{
    json::{self, derive},
    request,
};
use std::{borrow, collections};

/// so many places the first member of a `BTreeMap` takes at once
const NODE: usize = 11;

impl<'a, W, M, T: crate::Decode<'a, M>> crate::Decode<'a, W> for Option<T>
where
    W: derive::Whole<Parts = (M, ())>,
    (M, ()): derive::Parts<Whole = W>,
{
    const INLINE: bool = true;

    #[inline(always)]
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        if from.is_null() {
            Ok(None)
        } else {
            match from.read() {
                Ok(value) => Ok(Some(value)),
                Err(error) => Err(error),
            }
        }
    }

    fn missing() -> Result<Self, request::Invalid> {
        Ok(None)
    }
}

impl<'a, W, M, T: crate::Decode<'a, M>> crate::Decode<'a, W> for Result<T, json::Error>
where
    W: derive::Whole<Parts = (M, ())>,
    (M, ()): derive::Parts<Whole = W>,
{
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        let mut near = from.clone();
        let value = near.read();
        from.skip()?;
        Ok(match value {
            Ok(value) if near.place.at == from.place.at => Ok(value),
            Err(error) if !error.cause.is_broken() => Err(error),
            Ok(_) | Err(_) => Err(near.fail(request::Invalid::Type)),
        })
    }

    fn missing() -> Result<Self, request::Invalid> {
        T::missing().map(Ok)
    }
}

impl<'a, W, M, T: crate::Decode<'a, M>> crate::Decode<'a, W> for Box<T>
where
    W: derive::Whole<Parts = (M, ())>,
    (M, ()): derive::Parts<Whole = W>,
{
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        match from.read() {
            Ok(value) => Ok(Self::new(value)),
            Err(error) => Err(error),
        }
    }

    fn missing() -> Result<Self, request::Invalid> {
        T::missing().map(Self::new)
    }
}

impl<'a, W, M, T: crate::Decode<'a, M>> crate::Decode<'a, W> for Vec<T>
where
    W: derive::Whole<Parts = (M, ())>,
    (M, ()): derive::Parts<Whole = W>,
{
    const INLINE: bool = true;

    #[inline(always)]
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        let mut items = Self::new();
        match from.list() {
            Ok(mut list) => loop {
                match list.item() {
                    Ok(Some(value)) => match value.read() {
                        Ok(item) => {
                            if items.len() == items.capacity() {
                                use crate::json::read::grown;
                                let (left, had) = (value.place.left, items.len());
                                let Some(left) = grown::<T>(left, had) else {
                                    break Err(value.fail(request::Invalid::Room));
                                };
                                value.place.left = left;
                            }
                            items.push(item);
                        }
                        Err(error) => break Err(error),
                    },
                    Ok(None) => break Ok(items),
                    Err(error) => break Err(error),
                }
            },
            Err(error) => Err(error),
        }
    }
}

impl<'a, W, M, T: crate::Decode<'a, M>, const N: usize> crate::Decode<'a, W> for [T; N]
where
    W: derive::Whole<Parts = (M, ())>,
    (M, ()): derive::Parts<Whole = W>,
{
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        let mut list = from.list()?;
        let mut items = Vec::with_capacity(N);
        while let Some(value) = list.item()? {
            if items.len() == N {
                return Err(value.fail(request::Invalid::Long));
            }
            items.push(value.read()?);
        }
        items
            .try_into()
            .map_err(|_short| from.fail(request::Invalid::Type))
    }
}

impl<'a, W, M, K, V> crate::Decode<'a, W> for collections::BTreeMap<K, V>
where
    W: derive::Whole<Parts = (M, ())>,
    (M, ()): derive::Parts<Whole = W>,
    K: From<borrow::Cow<'a, str>> + Ord,
    V: crate::Decode<'a, M>,
{
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        let mut pairs = Self::new();
        let mut object = from.object()?;
        let mut first = NODE * size_of::<(K, V)>() + 64;
        while let Some((name, value)) = object.named()? {
            use std::{collections::btree_map::Entry, mem::take};
            let Entry::Vacant(place) = pairs.entry(K::from(name)) else {
                return Err(value.fail(request::Invalid::Twice));
            };
            use crate::json::read::weight;
            let more = weight::<(K, V)>() + 2 * size_of::<(K, V)>();
            value.place.pay(take(&mut first) + more)?;
            place.insert(value.read()?);
        }
        Ok(pairs)
    }
}
