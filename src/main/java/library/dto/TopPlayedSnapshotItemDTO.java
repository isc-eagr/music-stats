package library.dto;

/**
 * Represents one item (artist, song, or genre) within a top-3 snapshot.
 */
public class TopPlayedSnapshotItemDTO {
    private Integer itemId;
    private String itemName;
    private String secondaryName;   // artist name for songs
    private Integer genderId;
    private String genderName;
    private int position;           // 1, 2, or 3
    private int playsCount;              // cumulative plays at this snapshot (end)
    private int playsAtSnapshotStart;    // cumulative plays for each item when this snapshot configuration began

    /**
     * Movement compared to the previous snapshot:
     * "NEW" = item was not in the previous top-3 (show purple),
     * "CLIMBED" = item moved to a better (lower-number) position (show green),
     * "DROPPED" = item moved to a worse (higher-number) position (show red),
     * null = no change / first snapshot.
     */
    private String movement;

    public Integer getItemId() { return itemId; }
    public void setItemId(Integer itemId) { this.itemId = itemId; }

    public String getItemName() { return itemName; }
    public void setItemName(String itemName) { this.itemName = itemName; }

    public String getSecondaryName() { return secondaryName; }
    public void setSecondaryName(String secondaryName) { this.secondaryName = secondaryName; }

    public Integer getGenderId() { return genderId; }
    public void setGenderId(Integer genderId) { this.genderId = genderId; }

    public String getGenderName() { return genderName; }
    public void setGenderName(String genderName) { this.genderName = genderName; }

    public int getPosition() { return position; }
    public void setPosition(int position) { this.position = position; }

    public int getPlaysCount() { return playsCount; }
    public void setPlaysCount(int playsCount) { this.playsCount = playsCount; }

    public int getPlaysAtSnapshotStart() { return playsAtSnapshotStart; }
    public void setPlaysAtSnapshotStart(int playsAtSnapshotStart) { this.playsAtSnapshotStart = playsAtSnapshotStart; }

    public String getMovement() { return movement; }
    public void setMovement(String movement) { this.movement = movement; }
}
