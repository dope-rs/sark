use std::{
    mem::{MaybeUninit, align_of, offset_of, size_of},
    ops::ControlFlow,
    ptr::{self, NonNull},
};

use o3::mem::slot;

use crate::{
    body::{self, admit, credit, flow},
    route,
};
use sark_http::request::Id;

#[repr(C)]
pub struct Buffered<Tag, H, B, Prefix = ()> {
    pub tag: Tag,
    pub prefix: Prefix,
    pub head: H,
    pub body: B,
}

impl<Tag, H, B, Prefix> Buffered<Tag, H, B, Prefix> {
    const fn assert_fit<Root, Next>() {
        assert!(size_of::<Root>() >= size_of::<Self>());
        assert!(align_of::<Root>() >= align_of::<Self>());
        assert!(size_of::<Root>() >= size_of::<Buffered<Tag, H, Next, Prefix>>());
        assert!(align_of::<Root>() >= align_of::<Buffered<Tag, H, Next, Prefix>>());
    }

    const fn assert_reuse<Root, Next>() {
        Self::assert_fit::<Root, Next>();
        assert!(offset_of!(Self, prefix) == offset_of!(Buffered<Tag, H, Next, Prefix>, prefix));
        assert!(offset_of!(Self, head) == offset_of!(Buffered<Tag, H, Next, Prefix>, head));
        assert!(offset_of!(Self, body) == offset_of!(Buffered<Tag, H, Next, Prefix>, body));
    }

    pub fn body<'a, O: credit::Origin>(
        mut owner: credit::raw::Loan<&'a mut Self, O>,
    ) -> credit::raw::Loan<&'a mut B, O> {
        let pointer = owner.as_mut_ptr();
        // SAFETY: this initialized field retains the exclusive product's origin.
        unsafe {
            owner.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                (*pointer.as_ptr()).body
            )))
        }
    }
}

impl<Tag: Copy, H, B, Prefix: Copy> Buffered<Tag, H, B, Prefix> {
    /// Moves the head while the body keeps its original slot and credit origin.
    pub fn take<'a, O: credit::Origin>(
        owner: credit::raw::Loan<slot::Occupied<'a, Self>, O>,
    ) -> (H, credit::raw::Loan<slot::Occupied<'a, B>, O>) {
        let mut owner = owner.into_uninit();
        let pointer = owner.as_mut_ptr().cast::<Self>();
        // SAFETY: the consumed product owns this initialized head exactly once.
        let head = unsafe { ptr::addr_of!((*pointer.as_ptr()).head).read() };
        // SAFETY: body is initialized in the same exclusive backing; tag is Copy.
        let body = unsafe {
            owner.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                (*pointer.as_ptr()).body
            )))
        };
        (head, body)
    }
}

impl<Tag: Copy, H, B: body::Release, Prefix> body::Release for Buffered<Tag, H, B, Prefix> {
    fn amount(&self) -> credit::Amount {
        self.body.amount()
    }
}

impl<'d, T: Copy, H, C: flow::raw::Buffer<'d>, I: Copy, R: Copy, P>
    Buffered<T, H, flow::raw::Receiver<'d, C, I, R>, P>
{
    /// # Safety
    /// Input owns both complete Buffered layouts at this base; only the returned body is initialized.
    pub unsafe fn start<'a, Root, O: credit::Origin>(
        input: credit::raw::Loan<&'a mut MaybeUninit<Root>, O>,
        start: admit::Start,
    ) -> ControlFlow<
        credit::raw::Loan<slot::Occupied<'a, flow::raw::Receiver<'d, C, I, R, admit::Buffered>>, O>,
        credit::raw::Loan<slot::Occupied<'a, flow::raw::Receiver<'d, C, I, R>>, O>,
    > {
        const { Self::assert_fit::<Root, flow::raw::Receiver<'d, C, I, R, admit::Buffered>>() };
        let mut input = input.into_vacant();
        let pointer = input.as_mut_ptr();
        match start {
            admit::Start::Open(track) => {
                let layout = pointer.cast::<Self>().as_ptr();
                // SAFETY: this original vacancy admits the complete Open layout.
                let out = unsafe { ptr::addr_of_mut!((*layout).body) };
                let body = flow::raw::Receiver::<C, I, R>::start(
                    unsafe { slot::raw::Vacant::new(&mut *out.cast::<MaybeUninit<_>>()) },
                    Default::default(),
                    track,
                );
                let mut body = body.into_uninit();
                let out = NonNull::from(body.get_mut()).cast();
                // SAFETY: start initialized the selected field in this credit loan.
                ControlFlow::Continue(unsafe { input.project(out) })
            }
            admit::Start::Finished(track) => {
                let layout = pointer
                    .cast::<Buffered<T, H, flow::raw::Receiver<'d, C, I, R, admit::Buffered>, P>>()
                    .as_ptr();
                // SAFETY: this original vacancy admits the complete Buffered layout.
                let out = unsafe { ptr::addr_of_mut!((*layout).body) };
                let body =
                    unsafe {
                        slot::raw::Vacant::new(&mut *out.cast::<MaybeUninit<
                            flow::raw::Receiver<'d, C, I, R, admit::Buffered>,
                        >>())
                    }
                    .insert(track.into());
                let mut body = body.into_uninit();
                let out = NonNull::from(body.get_mut()).cast();
                // SAFETY: insert initialized the selected field in this credit loan.
                ControlFlow::Break(unsafe { input.project(out) })
            }
        }
    }

    /// # Safety
    /// Input is the original backing containing Self. All other live fields are disjoint from
    /// the successor body, and the caller retains destruction and final tag publication.
    pub unsafe fn buffer<Root, O: credit::Origin>(
        input: &mut credit::raw::Loan<slot::raw::Vacant<'_, Root>, O>,
    ) -> Result<(), body::Error> {
        const { Self::assert_reuse::<Root, flow::raw::Receiver<'d, C, I, R, admit::Buffered>>() };
        let pointer = input.as_mut_ptr().cast::<Self>().as_ptr();
        // SAFETY: the body pointer comes from this full backing; no narrower loan is passed on.
        unsafe { flow::raw::Receiver::into_body_at(ptr::addr_of_mut!((*pointer).body)) }
    }
}

impl<'d, T: Copy, H, C: flow::raw::Codec<'d>, I: Copy, R: Copy, P: Copy>
    Buffered<T, H, flow::raw::Receiver<'d, C, I, R>, P>
{
    /// # Safety
    /// Input is the original backing containing Self; tag selects its admitted Finished variant.
    /// Head and prefix retain their sole owners outside both complete body layouts.
    pub unsafe fn close<Root, O: credit::Origin>(
        input: &mut credit::raw::Loan<slot::raw::Vacant<'_, Root>, O>,
        tag: T,
    ) -> Result<(), body::Error> {
        const { Self::assert_reuse::<Root, flow::raw::Receiver<'d, C, I, R, admit::Finished>>() };
        let pointer = input.as_mut_ptr().cast::<Self>().as_ptr();
        // SAFETY: only the full backing supplies the source and successor's shared body address.
        unsafe { flow::raw::Receiver::close_at(ptr::addr_of_mut!((*pointer).body))? };
        // SAFETY: both products start with the same tag. The successor body is now initialized.
        unsafe { ptr::addr_of_mut!((*pointer).tag).write(tag) };
        Ok(())
    }
}

impl<'d, T: Copy, H, C: flow::raw::Codec<'d>, I: Copy, R: Copy, A: Copy>
    Buffered<T, H, flow::raw::Receiver<'d, C, I, R, admit::Finished, A>, Id<'d>>
{
    pub fn finish<Q>(owner: slot::Occupied<'_, Self>, part: C::Part) -> Q::Ready
    where
        Q: route::Own<'d, I, R, Fields = H, Codec = C>,
    {
        let mut owner = owner.into_uninit();
        let pointer = owner.get_mut().as_mut_ptr();
        // SAFETY: the sole product owner is consumed; the Copy tag has no destructor.
        let id = unsafe { ptr::addr_of!((*pointer).prefix).read() };
        let fields = unsafe { ptr::addr_of!((*pointer).head).read() };
        // SAFETY: only this disjoint body remains initialized in the product.
        let body: slot::Occupied<'_, flow::raw::Receiver<'d, C, I, R, admit::Finished, A>> = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::addr_of_mut!((*pointer).body).cast::<MaybeUninit<_>>(),
            )
            .assume_init()
        };
        Q::finish(fields, body, part, id)
    }
}

impl<'d, T: Copy, H, I: Copy, R: Copy, C, A: credit::Balance>
    Buffered<T, H, flow::raw::Receiver<'d, C, I, R, admit::Finished, A>, Id<'d>>
where
    C: flow::raw::Codec<'d, Buffer: flow::raw::Buffer<'d, Credit = A>>,
{
    pub fn request<Q, O: credit::Origin, E: credit::Evidence>(
        loan: credit::raw::Loan<slot::Occupied<'_, Self>, O>,
        part: C::Part,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
    ) -> Q::Ready
    where
        Q: route::Own<'d, I, R, Fields = H, Codec = C>,
    {
        let value = loan.value;
        let amount = body::Release::amount(&value.body);
        let request = Self::finish::<Q>(value, part);
        credit::Mutation::BuildReady.record(event);
        ledger.admit(amount, event);
        request
    }
}

impl<'d, T: Copy, H, C: flow::raw::Codec<'d>, I: Copy, R: Copy>
    Buffered<
        T,
        H,
        flow::raw::Receiver<
            'd,
            C,
            I,
            R,
            admit::Finished,
            <C::Buffer as flow::raw::Buffer<'d>>::Parts,
        >,
        Id<'d>,
    >
{
    pub fn buffered<'a>(
        mut output: slot::raw::Vacant<'a, Self>,
        fields: H,
        id: Id<'d>,
        body: flow::raw::Receiver<
            'd,
            C::Buffer,
            I,
            R,
            admit::Buffered,
            <C::Buffer as flow::raw::Buffer<'d>>::Parts,
        >,
        tag: T,
    ) -> Result<slot::Occupied<'a, Self>, route::Reject> {
        let pointer = output.get_mut().as_mut_ptr();
        // SAFETY: this disjoint body field is inside the final product vacancy.
        let body = flow::raw::Receiver::<
            'd,
            C,
            I,
            R,
            admit::Finished,
            <C::Buffer as flow::raw::Buffer<'d>>::Parts,
        >::buffered(
            unsafe {
                slot::raw::Vacant::new(
                    &mut *ptr::addr_of_mut!((*pointer).body).cast::<MaybeUninit<_>>(),
                )
            },
            id,
            body,
        );
        let body = match body {
            Ok(body) => body,
            Err(error) => {
                let rejected = C::reject_init(&error);
                drop(error);
                drop(fields);
                return Err(rejected);
            }
        };
        body.into_uninit();
        // SAFETY: body is initialized; all remaining fields are installed once.
        unsafe {
            ptr::addr_of_mut!((*pointer).prefix).write(id);
            ptr::addr_of_mut!((*pointer).head).write(fields);
            ptr::addr_of_mut!((*pointer).tag).write(tag);
            Ok(output.assume_init())
        }
    }
}

impl<'d, T: Copy, H, C: flow::raw::Codec<'d>, I: Copy, R: Copy>
    Buffered<T, H, flow::raw::Receiver<'d, C, I, R>, Id<'d>>
{
    /// # Safety
    /// The original root admits both product layouts at its base.
    pub unsafe fn initialize<'a, Root, O: credit::Origin>(
        output: &'a mut credit::raw::Loan<slot::raw::Vacant<'_, Root>, O>,
        fields: H,
        id: Id<'d>,
        start: admit::Start,
        [open, finished]: [T; 2],
    ) -> Result<
        ControlFlow<
            credit::raw::Loan<
                slot::Occupied<
                    'a,
                    Buffered<T, H, flow::raw::Receiver<'d, C, I, R, admit::Finished>, Id<'d>>,
                >,
                O,
            >,
            credit::raw::Loan<slot::Occupied<'a, Self>, O>,
        >,
        route::Reject,
    > {
        const { Self::assert_fit::<Root, flow::raw::Receiver<'d, C, I, R, admit::Finished>>() };
        let mut output = output.reborrow().into_vacant();
        let root = output.as_mut_ptr();
        let error = match start {
            admit::Start::Open(track) => {
                let pointer = root.cast::<Self>();
                // SAFETY: the full root admits this exact Open product.
                let body = C::start::<I, R, <C::Buffer as flow::raw::Buffer<'d>>::Credit, usize>(
                    unsafe {
                        slot::raw::Vacant::new(
                            &mut *ptr::addr_of_mut!((*pointer.as_ptr()).body)
                                .cast::<MaybeUninit<_>>(),
                        )
                    },
                    id,
                    Default::default(),
                    track,
                );
                match body {
                    Ok(body) => {
                        body.into_uninit();
                        // SAFETY: the complete product is initialized before its tag is visible.
                        unsafe {
                            ptr::addr_of_mut!((*pointer.as_ptr()).prefix).write(id);
                            ptr::addr_of_mut!((*pointer.as_ptr()).head).write(fields);
                            ptr::addr_of_mut!((*pointer.as_ptr()).tag).write(open);
                            return Ok(ControlFlow::Continue(output.project(pointer)));
                        }
                    }
                    Err(error) => error,
                }
            }
            admit::Start::Finished(track) => {
                let pointer = root.cast::<Buffered<
                    T,
                    H,
                    flow::raw::Receiver<'d, C, I, R, admit::Finished>,
                    Id<'d>,
                >>();
                // SAFETY: the full root admits this exact Finished product.
                let body = flow::raw::Receiver::<'d, C, I, R, admit::Finished>::buffered(
                    unsafe {
                        slot::raw::Vacant::new(
                            &mut *ptr::addr_of_mut!((*pointer.as_ptr()).body)
                                .cast::<MaybeUninit<_>>(),
                        )
                    },
                    id,
                    track.into(),
                );
                match body {
                    Ok(body) => {
                        body.into_uninit();
                        // SAFETY: the complete product is initialized before its tag is visible.
                        unsafe {
                            ptr::addr_of_mut!((*pointer.as_ptr()).prefix).write(id);
                            ptr::addr_of_mut!((*pointer.as_ptr()).head).write(fields);
                            ptr::addr_of_mut!((*pointer.as_ptr()).tag).write(finished);
                            return Ok(ControlFlow::Break(output.project(pointer)));
                        }
                    }
                    Err(error) => error,
                }
            }
        };
        let rejected = C::reject_init(&error);
        drop(error);
        drop(fields);
        Err(rejected)
    }
}
