//! Planned handoff travels on the same versioned control as publication.
//! A pending offer grants no authority. Acceptance must replace that exact
//! revision and preserve its selected root.
use super::{
    Control, ControlStore, Identity, Instant, MidgeError, MidgeResult, ObjectMetadata,
    OperationDeadline, Root, Writer,
};

pub struct Handoff<'a> {
    store: &'a ControlStore,
    owner: Identity,
    control: Control,
    version: ObjectMetadata,
    selected: super::Snapshot,
    valid_until: Instant,
}

impl Writer<'_> {
    /// Consume the incumbent after admission has stopped and all logged writes
    /// and unlogged family flushes have reached the supplied shared selection.
    /// The coordinator owns the drain. This step checks its exact final root.
    ///
    /// # Errors
    /// Refuses a stale cut or invalid target. On uncertainty the incumbent must
    /// stop. Its target can recover the pending offer from the control object.
    pub fn offer_handoff(
        mut self,
        target: Identity,
        drained: &Root,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        self.check()?;
        if target == [0; 16] || target == self.current.owner {
            return Err(MidgeError::InvalidArgument("invalid handoff target".into()));
        }
        if drained != &self.selected {
            return Err(MidgeError::Fenced("handoff selection changed".into()));
        }
        let offer = Control {
            handoff: Some(target),
            ..self.current.successor()?
        };
        self.apply(offer, deadline)
    }
}

impl ControlStore {
    /// Read the exact offer for this candidate. The candidate must verify the
    /// referenced history and prepare its cache before accepting the offer.
    ///
    /// # Errors
    /// Fails closed on corrupt control data, a different target or expiry.
    pub fn pending_handoff(
        &self,
        owner: Identity,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Handoff<'_>> {
        let (control, version, selected) = self.recover(deadline)?;
        if control.handoff != Some(owner) {
            return Err(MidgeError::Fenced("no handoff for this writer".into()));
        }
        let valid_until = self.valid_until(control.expires.saturating_sub(self.skew))?;
        let offer = Handoff {
            store: self,
            owner,
            control,
            version,
            selected,
            valid_until,
        };
        offer.check()?;
        Ok(offer)
    }
}

impl<'a> Handoff<'a> {
    fn check(&self) -> MidgeResult<()> {
        if self
            .store
            .clock
            .now_millis()
            .saturating_add(self.store.skew)
            >= self.control.expires
            || Instant::now() >= self.valid_until
        {
            return Err(MidgeError::Fenced("handoff expired".into()));
        }
        Ok(())
    }

    #[must_use]
    pub fn selected(&self) -> &Root {
        &self.selected.root
    }

    /// # Errors
    /// A conflict, lost authority or unresolved response cannot grant a writer.
    pub fn accept(self, deadline: &OperationDeadline) -> MidgeResult<Writer<'a>> {
        self.check()?;
        self.store.claim(
            self.owner,
            &self.control,
            self.version,
            self.selected,
            deadline,
        )
    }
}
