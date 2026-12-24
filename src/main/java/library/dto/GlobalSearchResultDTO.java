package library.dto;

public class GlobalSearchResultDTO {

    private String type;
    private Integer id;
    private String name;
    private String artistName;
    private String detailUrl;
    private String imageUrl;
    private boolean hasImage;

    public GlobalSearchResultDTO() {
    }

    public GlobalSearchResultDTO(String type, Integer id, String name, String artistName, String detailUrl, String imageUrl, boolean hasImage) {
        this.type = type;
        this.id = id;
        this.name = name;
        this.artistName = artistName;
        this.detailUrl = detailUrl;
        this.imageUrl = imageUrl;
        this.hasImage = hasImage;
    }

    public String getType() {
        return type;
    }

    public Integer getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public String getArtistName() {
        return artistName;
    }

    public String getDetailUrl() {
        return detailUrl;
    }

    public String getImageUrl() {
        return imageUrl;
    }

    public boolean isHasImage() {
        return hasImage;
    }
}
