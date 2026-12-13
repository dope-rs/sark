use std::num::NonZero;

use o3::depot::{
    capacity::{self, Count},
    map,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Bound<R> {
    Zero(R),
    Below {
        resource: R,
        actual: usize,
        minimum: usize,
    },
    Count {
        resource: R,
        maximum: usize,
        error: capacity::Error,
    },
    Map {
        resource: R,
        error: capacity::Error,
    },
    Add {
        resource: R,
        left: usize,
        right: usize,
    },
    Mul {
        resource: R,
        left: usize,
        right: usize,
    },
}

impl<R> Bound<R> {
    pub fn try_required<const N: usize>(values: [(R, usize); N]) -> Result<(), Self> {
        for (resource, value) in values {
            Self::try_positive(resource, value)?;
        }
        Ok(())
    }

    pub fn try_positive(resource: R, value: usize) -> Result<NonZero<usize>, Self> {
        NonZero::new(value).ok_or(Self::Zero(resource))
    }

    pub fn try_nonzero(resource: R, value: usize) -> Result<NonZero<u32>, Self>
    where
        R: Copy,
    {
        Self::try_narrow(resource, Self::try_positive(resource, value)?)
    }

    pub fn try_minimum(resource: R, actual: usize, minimum: usize) -> Result<(), Self> {
        if actual < minimum {
            return Err(Self::Below {
                resource,
                actual,
                minimum,
            });
        }
        Ok(())
    }

    fn counted<T>(resource: R, result: Result<T, capacity::Error>) -> Result<T, Self> {
        result.map_err(|error| Self::Count {
            resource,
            maximum: Count::MAX.get(),
            error,
        })
    }

    pub fn try_count(resource: R, value: usize) -> Result<Count, Self> {
        Self::counted(resource, Count::try_from(value))
    }

    pub fn try_narrow(resource: R, value: NonZero<usize>) -> Result<NonZero<u32>, Self> {
        Self::counted(resource, Count::try_nonzero(value))
    }

    pub fn try_map(resource: R, value: usize) -> Result<map::Plan, Self> {
        map::Plan::new(value).map_err(|error| Self::Map { resource, error })
    }

    pub fn try_add(resource: R, left: usize, right: usize) -> Result<usize, Self> {
        left.checked_add(right).ok_or(Self::Add {
            resource,
            left,
            right,
        })
    }

    pub fn try_mul(resource: R, left: usize, right: usize) -> Result<usize, Self> {
        left.checked_mul(right).ok_or(Self::Mul {
            resource,
            left,
            right,
        })
    }
}
