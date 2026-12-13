use crate::wire;
use core::convert::Infallible;
use o3::{base::num, mem::slot};

pub trait Paths<S: slot::Shape, V> {
    type Permit: Copy;

    fn admit(bodyless: bool) -> Result<Self::Permit, wire::Failure>;
    fn place<'s, T: num::raw::Word, G>(
        permit: Self::Permit,
        space: &'s mut slot::Space<'_, S, G>,
        reserve: &slot::Reserve<'_, S, T, G>,
    ) -> slot::Vacant<'s, V, G>;
    fn publish<T: num::raw::Word, G>(
        permit: Self::Permit,
        reserve: slot::Reserve<'_, S, T, G>,
        slot: slot::Occupied<'_, V, G>,
        work: bool,
    );
}

impl<S: slot::Shape, V> Paths<S, V> for () {
    type Permit = Infallible;

    fn admit(_: bool) -> Result<Infallible, wire::Failure> {
        Err(wire::Failure::BadRequest)
    }

    fn place<'s, T: num::raw::Word, G>(
        permit: Infallible,
        _: &'s mut slot::Space<'_, S, G>,
        _: &slot::Reserve<'_, S, T, G>,
    ) -> slot::Vacant<'s, V, G> {
        match permit {}
    }

    fn publish<T: num::raw::Word, G>(
        permit: Infallible,
        _: slot::Reserve<'_, S, T, G>,
        _: slot::Occupied<'_, V, G>,
        _: bool,
    ) {
        match permit {}
    }
}

impl<S: slot::Shape, V, P, W> Paths<S, V> for (P, W)
where
    P: slot::Path<S, Value = V>,
    W: slot::Path<S, Value = V>,
{
    type Permit = ();

    fn admit(bodyless: bool) -> Result<(), wire::Failure> {
        if bodyless {
            Err(wire::Failure::BadRequest)
        } else {
            Ok(())
        }
    }

    fn place<'s, T: num::raw::Word, G>(
        (): (),
        space: &'s mut slot::Space<'_, S, G>,
        reserve: &slot::Reserve<'_, S, T, G>,
    ) -> slot::Vacant<'s, V, G> {
        space.place::<P>(reserve)
    }

    fn publish<T: num::raw::Word, G>(
        (): (),
        reserve: slot::Reserve<'_, S, T, G>,
        slot: slot::Occupied<'_, V, G>,
        work: bool,
    ) {
        if work {
            reserve.insert::<W>(slot);
        } else {
            reserve.insert::<P>(slot);
        }
    }
}
