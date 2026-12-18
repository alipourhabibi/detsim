package sim

// VolumeCreate makes an empty volume, or does nothing if it exists.
type VolumeCreate struct{ Name string }

func (v VolumeCreate) String() string { return "volume-create name=" + v.Name }

func (v VolumeCreate) apply(s *Sim) {
	if err := checkSegment(v.Name); err != nil {
		s.refuse("", "volume-create", err.Error())
		return
	}
	s.createVolume(v.Name)
}

// VolumeWipe empties a volume, synced writes and all: the disk died. A
// process that has it keeps running and reads an empty volume.
type VolumeWipe struct{ Name string }

func (v VolumeWipe) String() string { return "volume-wipe name=" + v.Name }

func (v VolumeWipe) apply(s *Sim) {
	vol, ok := s.volumes[v.Name]
	if !ok {
		s.refuse("", "volume-wipe", "no such volume")
		return
	}
	vol.store.Wipe()
	vol.cache = ""
	s.emit(Record{Kind: RecWipe, Name: v.Name})
}
