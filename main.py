import requests
import time
from typing import Dict, List, Any, Iterator, Optional, Generator
from urllib.parse import urlencode, urljoin, urlparse, parse_qs
import json
import math

class PaginatedAPIFetcher:
    """
    Advanced paginated API data fetcher with support for multiple pagination styles
    and memory-efficient data streaming
    """
    
    def __init__(self, base_url: str, headers: Optional[Dict[str, str]] = None, 
                 rate_limit_delay: float = 0.1, max_retries: int = 3):
        """
        Initialize the API fetcher
        
        Args:
            base_url: Base API URL
            headers: Request headers (e.g., for authentication)
            rate_limit_delay: Delay between requests to avoid rate limiting
            max_retries: Maximum number of retries for failed requests
        """
        self.base_url = base_url.rstrip('/')
        self.headers = headers or {}
        self.rate_limit_delay = rate_limit_delay
        self.max_retries = max_retries
        self.session = requests.Session()
        self.session.headers.update(self.headers)
    
    def _make_request(self, url: str, params: Optional[Dict] = None) -> requests.Response:
        """
        Make HTTP request with retry logic and error handling
        
        Args:
            url: Request URL
            params: Query parameters
            
        Returns:
            HTTP response object
        """
        for attempt in range(self.max_retries):
            try:
                response = self.session.get(url, params=params, timeout=30)
                
                # Rate limiting handling
                if response.status_code == 429:
                    retry_after = int(response.headers.get('Retry-After', 60))
                    print(f"Rate limited. Waiting {retry_after} seconds...")
                    time.sleep(retry_after)
                    continue
                
                response.raise_for_status()
                return response
                
            except requests.exceptions.RequestException as e:
                print(f"Request failed (attempt {attempt + 1}/{self.max_retries}): {e}")
                if attempt == self.max_retries - 1:
                    raise
                time.sleep(2 ** attempt)  # Exponential backoff
        
        raise requests.exceptions.RequestException("All retry attempts failed")
    
    def fetch_page_number_based(self, endpoint: str, page_size: int = 100, 
                              start_page: int = 1, max_pages: Optional[int] = None) -> Generator[Dict[str, Any], None, None]:
        """
        Fetch data from page-number based APIs
        
        Args:
            endpoint: API endpoint path
            page_size: Number of items per page
            start_page: Starting page number
            max_pages: Maximum number of pages to fetch (None for all pages)
            
        Yields:
            Page data as dictionary
        """
        page = start_page
        total_fetched = 0
        
        while True:
            if max_pages and page > max_pages:
                break
            
            params = {
                'page': page,
                'per_page': page_size
            }
            
            url = f"{self.base_url}/{endpoint.lstrip('/')}"
            print(f"📄 Fetching page {page}...")
            
            try:
                response = self._make_request(url, params)
                data = response.json()
                
                # Handle different response formats
                items = self._extract_items(data)
                
                if not items:
                    print("No more data available.")
                    break
                
                yield {
                    'page': page,
                    'page_size': page_size,
                    'total_fetched': total_fetched + len(items),
                    'data': items,
                    'response_metadata': {
                        'status_code': response.status_code,
                        'headers': dict(response.headers)
                    }
                }
                
                total_fetched += len(items)
                
                # Check if we've reached the last page
                if len(items) < page_size:
                    print(f"Last page reached. Got {len(items)} items instead of {page_size}.")
                    break
                
                page += 1
                time.sleep(self.rate_limit_delay)
                
            except Exception as e:
                print(f"Error fetching page {page}: {e}")
                break
    
    def fetch_offset_based(self, endpoint: str, limit: int = 100, 
                          start_offset: int = 0, max_items: Optional[int] = None) -> Generator[Dict[str, Any], None, None]:
        """
        Fetch data from offset-based APIs
        
        Args:
            endpoint: API endpoint path
            limit: Number of items per request
            start_offset: Starting offset
            max_items: Maximum total items to fetch
            
        Yields:
            Page data as dictionary
        """
        offset = start_offset
        total_fetched = 0
        
        while True:
            if max_items and total_fetched >= max_items:
                break
            
            current_limit = min(limit, max_items - total_fetched) if max_items else limit
            
            params = {
                'offset': offset,
                'limit': current_limit
            }
            
            url = f"{self.base_url}/{endpoint.lstrip('/')}"
            print(f"📊 Fetching offset {offset}...")
            
            try:
                response = self._make_request(url, params)
                data = response.json()
                
                items = self._extract_items(data)
                
                if not items:
                    print("No more data available.")
                    break
                
                yield {
                    'offset': offset,
                    'limit': current_limit,
                    'total_fetched': total_fetched + len(items),
                    'data': items,
                    'response_metadata': {
                        'status_code': response.status_code,
                        'headers': dict(response.headers)
                    }
                }
                
                total_fetched += len(items)
                offset += len(items)
                
                # Stop if we got fewer items than requested
                if len(items) < current_limit:
                    print(f"Last batch reached. Got {len(items)} items instead of {current_limit}.")
                    break
                
                time.sleep(self.rate_limit_delay)
                
            except Exception as e:
                print(f"Error fetching offset {offset}: {e}")
                break
    
    def fetch_cursor_based(self, endpoint: str, page_size: int = 100, 
                          cursor_param: str = 'cursor', max_pages: Optional[int] = None) -> Generator[Dict[str, Any], None, None]:
        """
        Fetch data from cursor-based APIs (like Twitter, Slack)
        
        Args:
            endpoint: API endpoint path
            page_size: Number of items per page
            cursor_param: Name of the cursor parameter
            max_pages: Maximum number of pages to fetch
            
        Yields:
            Page data as dictionary
        """
        next_cursor = None
        total_fetched = 0
        page = 1
        
        while True:
            if max_pages and page > max_pages:
                break
                
            params = {
                'limit': page_size
            }
            
            if next_cursor:
                params[cursor_param] = next_cursor
            
            url = f"{self.base_url}/{endpoint.lstrip('/')}"
            print(f"🎯 Fetching page {page} with cursor...")
            
            try:
                response = self._make_request(url, params)
                data = response.json()
                
                items = self._extract_items(data)
                next_cursor = self._extract_next_cursor(data)
                
                if not items:
                    print("No more data available.")
                    break
                
                yield {
                    'page': page,
                    'cursor': next_cursor,
                    'total_fetched': total_fetched + len(items),
                    'data': items,
                    'response_metadata': {
                        'status_code': response.status_code,
                        'headers': dict(response.headers)
                    }
                }
                
                total_fetched += len(items)
                page += 1
                
                # Stop if no next cursor
                if not next_cursor:
                    print("No next cursor found - end of data.")
                    break
                
                time.sleep(self.rate_limit_delay)
                
            except Exception as e:
                print(f"Error fetching page {page}: {e}")
                break
    
    def fetch_link_header_based(self, endpoint: str, page_size: int = 100, 
                              max_pages: Optional[int] = None) -> Generator[Dict[str, Any], None, None]:
        """
        Fetch data from APIs using Link headers (like GitHub)
        
        Args:
            endpoint: API endpoint path
            page_size: Number of items per page
            max_pages: Maximum number of pages to fetch
            
        Yields:
            Page data as dictionary
        """
        url = f"{self.base_url}/{endpoint.lstrip('/')}"
        params = {'per_page': page_size}
        page = 1
        total_fetched = 0
        
        while url:
            if max_pages and page > max_pages:
                break
                
            print(f"🔗 Fetching page {page} from {url}...")
            
            try:
                response = self._make_request(url, params)
                data = response.json()
                
                items = self._extract_items(data)
                
                if not items:
                    print("No more data available.")
                    break
                
                yield {
                    'page': page,
                    'url': url,
                    'total_fetched': total_fetched + len(items),
                    'data': items,
                    'response_metadata': {
                        'status_code': response.status_code,
                        'headers': dict(response.headers)
                    }
                }
                
                total_fetched += len(items)
                page += 1
                
                # Get next page URL from Link header
                link_header = response.headers.get('Link', '')
                next_url = self._parse_link_header(link_header).get('next')
                
                if not next_url:
                    print("No next page link found - end of data.")
                    break
                
                url = next_url
                params = None  # URL already contains parameters
                time.sleep(self.rate_limit_delay)
                
            except Exception as e:
                print(f"Error fetching page {page}: {e}")
                break
    
    def _extract_items(self, data: Any) -> List[Any]:
        """
        Extract items from API response based on common patterns
        
        Args:
            data: Parsed JSON response
            
        Returns:
            List of items
        """
        if isinstance(data, list):
            return data
        elif isinstance(data, dict):
            # Common response formats
            for key in ['items', 'data', 'results', 'users', 'repos', 'entries']:
                if key in data and isinstance(data[key], list):
                    return data[key]
            # If no list found, return the dict as a single item
            return [data]
        return []
    
    def _extract_next_cursor(self, data: Any) -> Optional[str]:
        """
        Extract next cursor from API response
        
        Args:
            data: Parsed JSON response
            
        Returns:
            Next cursor value or None
        """
        if isinstance(data, dict):
            # Common cursor field names
            for key in ['next_cursor', 'next_cursor_str', 'next_page_token', 'continuation_token']:
                if key in data and data[key]:
                    return data[key]
            
            # Check for pagination metadata
            if 'pagination' in data and isinstance(data['pagination'], dict):
                return data['pagination'].get('next_cursor')
            
            if 'meta' in data and isinstance(data['meta'], dict):
                return data['meta'].get('next_token')
        
        return None
    
    def _parse_link_header(self, link_header: str) -> Dict[str, str]:
        """
        Parse GitHub-style Link header
        
        Args:
            link_header: Link header value
            
        Returns:
            Dictionary of relation -> URL
        """
        links = {}
        if link_header:
            for link in link_header.split(','):
                parts = link.split(';')
                if len(parts) >= 2:
                    url = parts[0].strip(' <>')
                    rel = parts[1].strip().replace('rel="', '').replace('"', '')
                    links[rel] = url
        return links
    
    def estimate_total_pages(self, endpoint: str, page_size: int = 100) -> Optional[int]:
        """
        Estimate total number of pages (if API provides total count)
        
        Args:
            endpoint: API endpoint
            page_size: Items per page
            
        Returns:
            Estimated total pages or None
        """
        try:
            # Fetch first page to get total count
            url = f"{self.base_url}/{endpoint.lstrip('/')}"
            params = {'page': 1, 'per_page': 1}  # Minimal request
            
            response = self._make_request(url, params)
            data = response.json()
            
            # Look for total count in common locations
            total_count = None
            if isinstance(data, dict):
                for key in ['total_count', 'total', 'count', 'size']:
                    if key in data and isinstance(data[key], int):
                        total_count = data[key]
                        break
            
            if total_count:
                return math.ceil(total_count / page_size)
            
        except Exception as e:
            print(f"Could not estimate total pages: {e}")
        
        return None
    
    def close(self):
        """Close the session"""
        self.session.close()


# Specialized API fetchers for popular services
class GitHubAPIFetcher(PaginatedAPIFetcher):
    """GitHub API-specific fetcher"""
    
    def __init__(self, token: Optional[str] = None):
        headers = {
            'Accept': 'application/vnd.github.v3+json',
            'User-Agent': 'PaginatedAPIFetcher/1.0'
        }
        if token:
            headers['Authorization'] = f'token {token}'
        
        super().__init__('https://api.github.com', headers, rate_limit_delay=1.0)
    
    def fetch_user_repos(self, username: str, page_size: int = 30, max_pages: Optional[int] = None):
        """Fetch user repositories"""
        return self.fetch_link_header_based(f'/users/{username}/repos', page_size, max_pages)
    
    def fetch_org_repos(self, org: str, page_size: int = 30, max_pages: Optional[int] = None):
        """Fetch organization repositories"""
        return self.fetch_link_header_based(f'/orgs/{org}/repos', page_size, max_pages)


class JSONPlaceholderFetcher(PaginatedAPIFetcher):
    """JSONPlaceholder API fetcher (for testing)"""
    
    def __init__(self):
        super().__init__('https://jsonplaceholder.typicode.com')
    
    def fetch_posts(self, page_size: int = 10, max_pages: Optional[int] = None):
        """Fetch posts (page-based)"""
        return self.fetch_page_number_based('/posts', page_size, max_pages=max_pages)
    
    def fetch_comments(self, page_size: int = 20, max_pages: Optional[int] = None):
        """Fetch comments (page-based)"""
        return self.fetch_page_number_based('/comments', page_size, max_pages=max_pages)
    
    def fetch_users(self, page_size: int = 10, max_pages: Optional[int] = None):
        """Fetch users (page-based)"""
        return self.fetch_page_number_based('/users', page_size, max_pages=max_pages)


# Demonstration functions
def demo_page_based_pagination():
    """Demonstrate page-based pagination"""
    print("=== PAGE-BASED PAGINATION DEMO ===")
    
    fetcher = JSONPlaceholderFetcher()
    
    print("Fetching posts in pages...")
    total_items = 0
    
    for page_data in fetcher.fetch_posts(page_size=5, max_pages=3):
        page_num = page_data['page']
        items = page_data['data']
        
        print(f"\n📄 Page {page_num}:")
        for item in items[:2]:  # Show first 2 items per page
            print(f"   - {item['title'][:50]}...")
        
        if len(items) > 2:
            print(f"   ... and {len(items) - 2} more items")
        
        total_items += len(items)
    
    print(f"\n✅ Total items fetched: {total_items}")
    fetcher.close()


def demo_link_header_pagination():
    """Demonstrate Link header pagination (GitHub style)"""
    print("\n=== LINK HEADER PAGINATION DEMO ===")
    
    # Note: Using a public endpoint that doesn't require authentication
    fetcher = GitHubAPIFetcher()
    
    print("Fetching GitHub organization repositories...")
    total_repos = 0
    
    try:
        for page_data in fetcher.fetch_org_repos('github', page_size=5, max_pages=2):
            page_num = page_data['page']
            repos = page_data['data']
            
            print(f"\n🔗 Page {page_num}:")
            for repo in repos[:2]:  # Show first 2 repos per page
                print(f"   - {repo['name']} (⭐ {repo.get('stargazers_count', 'N/A')})")
            
            if len(repos) > 2:
                print(f"   ... and {len(repos) - 2} more repositories")
            
            total_repos += len(repos)
        
        print(f"\n✅ Total repositories fetched: {total_repos}")
        
    except Exception as e:
        print(f"❌ Error: {e}. This might be due to rate limiting.")
    
    fetcher.close()


def demo_offset_based_pagination():
    """Demonstrate offset-based pagination"""
    print("\n=== OFFSET-BASED PAGINATION DEMO ===")
    
    # Using a mock API simulation
    class MockOffsetFetcher(PaginatedAPIFetcher):
        def __init__(self):
            super().__init__('https://api.example.com')
        
        def _make_request(self, url: str, params=None):
            # Simulate API response
            class MockResponse:
                def __init__(self):
                    self.status_code = 200
                    self.headers = {}
                
                def json(self):
                    offset = params.get('offset', 0)
                    limit = params.get('limit', 10)
                    
                    # Generate mock data
                    items = []
                    for i in range(offset, offset + limit):
                        if i < 25:  # Total 25 items
                            items.append({
                                'id': i + 1,
                                'name': f'Item {i + 1}',
                                'value': i * 10
                            })
                    
                    return {'data': items}
            
            return MockResponse()
    
    fetcher = MockOffsetFetcher()
    
    print("Fetching data with offset-based pagination...")
    total_items = 0
    
    for page_data in fetcher.fetch_offset_based('/items', limit=5, max_items=15):
        offset = page_data['offset']
        items = page_data['data']
        
        print(f"\n📊 Offset {offset}:")
        for item in items:
            print(f"   - {item['name']}: {item['value']}")
        
        total_items += len(items)
    
    print(f"\n✅ Total items fetched: {total_items}")
    fetcher.close()


def demo_cursor_based_pagination():
    """Demonstrate cursor-based pagination"""
    print("\n=== CURSOR-BASED PAGINATION DEMO ===")
    
    # Using a mock API simulation
    class MockCursorFetcher(PaginatedAPIFetcher):
        def __init__(self):
            super().__init__('https://api.social.com')
            self._data = [{'id': i, 'content': f'Post {i}'} for i in range(1, 21)]
            self._cursor = 0
        
        def _make_request(self, url: str, params=None):
            class MockResponse:
                def __init__(self, data, next_cursor):
                    self.status_code = 200
                    self.headers = {}
                    self._data = data
                    self._next_cursor = next_cursor
                
                def json(self):
                    return {
                        'data': self._data,
                        'next_cursor': self._next_cursor
                    }
            
            limit = params.get('limit', 5)
            cursor = params.get('cursor')
            
            if cursor:
                start_idx = int(cursor)
            else:
                start_idx = 0
            
            end_idx = min(start_idx + limit, len(self._data))
            items = self._data[start_idx:end_idx]
            next_cursor = str(end_idx) if end_idx < len(self._data) else None
            
            return MockResponse(items, next_cursor)
    
    fetcher = MockCursorFetcher()
    
    print("Fetching data with cursor-based pagination...")
    total_items = 0
    
    for page_data in fetcher.fetch_cursor_based('/posts', page_size=4, max_pages=5):
        page_num = page_data['page']
        cursor = page_data['cursor']
        items = page_data['data']
        
        print(f"\n🎯 Page {page_num} (cursor: {cursor}):")
        for item in items:
            print(f"   - {item['content']}")
        
        total_items += len(items)
    
    print(f"\n✅ Total items fetched: {total_items}")
    fetcher.close()


def demo_memory_efficiency():
    """Demonstrate memory efficiency"""
    print("\n=== MEMORY EFFICIENCY DEMO ===")
    
    import psutil
    import os
    
    def get_memory_usage():
        process = psutil.Process(os.getpid())
        return process.memory_info().rss / 1024 / 1024  # MB
    
    fetcher = JSONPlaceholderFetcher()
    
    initial_memory = get_memory_usage()
    print(f"Initial memory: {initial_memory:.2f} MB")
    
    print("Fetching large dataset in pages...")
    total_items = 0
    
    for page_num, page_data in enumerate(fetcher.fetch_posts(page_size=10, max_pages=5), 1):
        items = page_data['data']
        total_items += len(items)
        
        current_memory = get_memory_usage()
        print(f"Page {page_num}: {len(items)} items, Memory: {current_memory:.2f} MB")
        
        # Process items (simulate some work)
        for item in items:
            _ = len(item['title'])  # Simple processing
    
    final_memory = get_memory_usage()
    print(f"\n📊 Memory Summary:")
    print(f"   Total items processed: {total_items}")
    print(f"   Final memory: {final_memory:.2f} MB")
    print(f"   Memory increase: {final_memory - initial_memory:.2f} MB")
    
    fetcher.close()


def interactive_api_explorer():
    """Interactive API explorer"""
    print("\n=== INTERACTIVE API EXPLORER ===")
    
    fetchers = {
        '1': ('JSONPlaceholder Posts', JSONPlaceholderFetcher(), 'fetch_posts'),
        '2': ('JSONPlaceholder Comments', JSONPlaceholderFetcher(), 'fetch_comments'),
        '3': ('JSONPlaceholder Users', JSONPlaceholderFetcher(), 'fetch_users'),
        '4': ('GitHub Repos (Public)', GitHubAPIFetcher(), 'fetch_org_repos')
    }
    
    while True:
        print("\n" + "="*50)
        print("API EXPLORER")
        print("="*50)
        print("Available APIs:")
        for key, (name, _, _) in fetchers.items():
            print(f"  {key}. {name}")
        print("  5. Exit")
        
        choice = input("\nSelect API (1-5): ").strip()
        
        if choice == '5':
            print("👋 Goodbye!")
            break
        
        if choice not in fetchers:
            print("❌ Invalid choice!")
            continue
        
        api_name, fetcher, method_name = fetchers[choice]
        
        try:
            page_size = input("Items per page (default 10): ").strip()
            page_size = int(page_size) if page_size.isdigit() else 10
            
            max_pages = input("Max pages to fetch (default 3, enter for all): ").strip()
            max_pages = int(max_pages) if max_pages.isdigit() else None
            
            print(f"\n🚀 Fetching from {api_name}...")
            
            method = getattr(fetcher, method_name)
            
            if method_name == 'fetch_org_repos':
                org = input("GitHub organization (default: 'github'): ").strip() or 'github'
                pages = method(org, page_size, max_pages)
            else:
                pages = method(page_size, max_pages)
            
            total_items = 0
            page_count = 0
            
            for page_data in pages:
                page_count += 1
                items = page_data['data']
                total_items += len(items)
                
                print(f"\n📄 Page {page_data.get('page', page_count)}:")
                print(f"   Items: {len(items)}")
                print(f"   Total so far: {total_items}")
                
                # Show sample items
                for i, item in enumerate(items[:3]):
                    if isinstance(item, dict):
                        # Try to show meaningful information
                        if 'title' in item:
                            print(f"   {i+1}. {item['title'][:60]}...")
                        elif 'name' in item:
                            print(f"   {i+1}. {item['name']}")
                        elif 'id' in item:
                            print(f"   {i+1}. Item ID: {item['id']}")
                        else:
                            print(f"   {i+1}. {str(item)[:50]}...")
                
                if len(items) > 3:
                    print(f"   ... and {len(items) - 3} more items")
                
                if max_pages and page_count >= max_pages:
                    print(f"\n⚠️  Reached maximum page limit ({max_pages})")
                    break
                
                # Ask to continue after each page
                if page_count < (max_pages or 100):
                    cont = input("\nContinue to next page? (y/n): ").strip().lower()
                    if cont not in ['y', 'yes']:
                        break
            
            print(f"\n✅ Finished! Fetched {total_items} items across {page_count} pages.")
            
        except Exception as e:
            print(f"❌ Error: {e}")
        
        finally:
            fetcher.close()


if __name__ == "__main__":
    # Run all demonstrations
    demo_page_based_pagination()
    demo_link_header_pagination()
    demo_offset_based_pagination()
    demo_cursor_based_pagination()
    demo_memory_efficiency()
    
    # Uncomment to try interactive mode
    # interactive_api_explorer()