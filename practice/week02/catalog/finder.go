package catalog

type Finder interface {
	FindByID(id int) (Book, error)
}

var _ Finder = (*Catalog)(nil)
