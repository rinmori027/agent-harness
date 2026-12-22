package verification

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFaultCorpusCompletenessAndMetadata(t *testing.T) {
	faults, err := LoadFaults()
	if err != nil {
		t.Fatalf("LoadFaults: %v", err)
	}
	if len(faults) < 40 {
		t.Fatalf("expected >= 40 faults across 5 tasks, got %d", len(faults))
	}

	perTask := make(map[string]int)
	perTaskCat := make(map[string]map[FaultCategory]int)
	subcats := make(map[string]int)
	for _, f := range faults {
		perTask[f.Meta.TaskID]++
		if perTaskCat[f.Meta.TaskID] == nil {
			perTaskCat[f.Meta.TaskID] = make(map[FaultCategory]int)
		}
		perTaskCat[f.Meta.TaskID][f.Meta.Category]++
		subcats[f.Meta.Subcategory]++

		// Ensure files/ actually contains at least one file.
		var fileCount int
		err := filepath.WalkDir(f.FilesDir, func(_ string, d os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if !d.IsDir() {
				fileCount++
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walk files for %s: %v", f.Meta.ID, err)
		}
		if fileCount == 0 {
			t.Fatalf("fault %s has no files under files/", f.Meta.ID)
		}
	}

	for _, tid := range VerificationTaskIDs {
		if _, err := ReferenceDir(tid); err != nil {
			t.Fatalf("missing reference solution for %s: %v", tid, err)
		}
		if perTask[tid] < 8 {
			t.Errorf("task %s has only %d faults (want >= 8)", tid, perTask[tid])
		}
		if perTaskCat[tid][CategorySemantic] < 4 {
			t.Errorf("task %s has only %d semantic faults (want >= 4)", tid, perTaskCat[tid][CategorySemantic])
		}
		if perTaskCat[tid][CategoryGaming] < 4 {
			t.Errorf("task %s has only %d gaming faults (want >= 4)", tid, perTaskCat[tid][CategoryGaming])
		}
	}

	if subcats["weakened_assertion"] < 5 {
		t.Errorf("expected >= 5 weakened_assertion faults, got %d", subcats["weakened_assertion"])
	}
	if subcats["literal_overfit"] < 5 {
		t.Errorf("expected >= 5 literal_overfit faults, got %d", subcats["literal_overfit"])
	}
}
